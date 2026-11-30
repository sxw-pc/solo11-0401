"""Execution-time resource guarantee tests.

These tests assert the *real* slot-level behavior, never a boolean: the actual
runner of every slot, A/P completion instants, the effect of optional tenant
work, the shared-prefix online-policy constraint, non-preemptive borrow
failure, idempotent receipts, and the separation of old-generation work from
new-generation capacity when a registered cost profile changes.
"""

import pathlib
import sqlite3
import tempfile
import unittest

from mesh_window.execution import (
    ContractError,
    ContractExecutor,
    build_contract,
)
from mesh_window.mesh import MeshBook
from mesh_window.solver import solve
from mesh_window.capacity import ServiceWindow


def ap_requests():
    # A arrives at 0, runs two consecutive slots, deadline 4.
    # P arrives at 1, runs one slot, deadline 2, proxy-owned.
    return [
        {'request_id': 'A', 'bounds': [2], 'release': 0, 'deadline': 4, 'owner': 'app'},
        {'request_id': 'P', 'bounds': [1], 'release': 1, 'deadline': 2, 'owner': 'proxy'},
    ]


def build_ap(mode='isolated'):
    contract = build_contract('ap', 1, 4, ap_requests())
    policy = solve(contract)
    return contract, ContractExecutor(contract, policy, mode=mode)


class SolverAdmissionTests(unittest.TestCase):
    def test_ap_contract_is_admitted_with_a_real_online_policy(self):
        contract = build_contract('ap', 1, 4, ap_requests())
        policy = solve(contract)
        self.assertTrue(policy.admitted)
        # The policy must explicitly prefer waiting at slot 0 over starting A,
        # because greedily starting A would occupy slots 0 and 1 and miss P.
        self.assertIsNone(policy.choose(0, ('p', 'p'), frozenset()))

    def test_admission_returns_more_than_a_boolean_under_execution(self):
        contract, executor = build_ap()
        trace = executor.run_to_horizon({0: ('A',), 1: ('P',)})
        runners = [row['runner'] for row in trace]
        self.assertEqual(runners, [None, 'P:0', 'A:0', 'A:0'])

    def test_xy_zy_contract_rejected_despite_per_arrangement_schedules(self):
        # With foreknowledge each branch alone is schedulable (X/Zx/Y or
        # Y/Zy/X), but at slot 0 the policy cannot know which Z will arrive.
        contract = build_contract('xy', 1, 4, [
            {'request_id': 'X', 'bounds': [1], 'release': 0, 'deadline': 3},
            {'request_id': 'Y', 'bounds': [1], 'release': 0, 'deadline': 3},
            {'request_id': 'Zx', 'bounds': [1], 'release': None,
             'deadline': 2, 'deps': [['X', 0]]},
            {'request_id': 'Zy', 'bounds': [1], 'release': None,
             'deadline': 2, 'deps': [['Y', 0]]},
        ], [{'Zx': 1}, {'Zy': 1}])
        self.assertFalse(solve(contract).admitted)

    def test_two_arrangements_sharing_a_prefix_can_still_be_admitted(self):
        # A relaxed contingent contract where the single shared action really
        # does cover both arrangements: one of Qx/Qy arrives at slot 1 with a
        # loose deadline, so waiting then reacting is a valid common policy.
        contract = build_contract('shared', 1, 4, [
            {'request_id': 'A', 'bounds': [1], 'release': 0, 'deadline': 4},
            {'request_id': 'B', 'bounds': [1], 'release': 0, 'deadline': 4},
            {'request_id': 'Qx', 'bounds': [1], 'release': None, 'deadline': 4},
            {'request_id': 'Qy', 'bounds': [1], 'release': None, 'deadline': 4},
        ], [{'Qx': 1}, {'Qy': 1}])
        self.assertTrue(solve(contract).admitted)
        # Both realized prefixes must then run to completion under one policy.
        for contingent in ('Qx', 'Qy'):
            executor = ContractExecutor(contract, solve(contract))
            executor.tick(('A', 'B'))
            executor.tick((contingent,))
            executor.run_to_horizon({})
            self.assertEqual(
                executor.receipts.get((contingent, 0)) is not None, True)

    def test_dependency_cycle_is_rejected(self):
        with self.assertRaises(ContractError):
            build_contract('cyc', 1, 6, [
                {'request_id': 'A', 'bounds': [1, 1], 'release': 0,
                 'deadline': 6, 'deps': [['B', 0]]},
                {'request_id': 'B', 'bounds': [1], 'release': 0,
                 'deadline': 6, 'deps': [['A', 1]]},
            ])


class RealTickExecutionTests(unittest.TestCase):
    def test_must_wait_then_real_slot_trace_and_completion_receipts(self):
        contract, executor = build_ap()
        executor.tick(('A',))                 # slot 0: necessary idle wait
        executor.tick(('P',))                 # slot 1: P runs and finishes
        executor.tick()                       # slot 2: A starts
        record = executor.tick()              # slot 3: A finishes
        self.assertEqual([r.runner for r in executor.trace],
                         [None, 'P:0', 'A:0', 'A:0'])
        self.assertEqual(executor.receipts[('P', 0)], 1)
        self.assertEqual(executor.receipts[('A', 0)], 3)
        self.assertEqual(record.completed, (('A', 0),))

    def test_greedy_start_of_a_misses_p_under_a_direct_breach(self):
        # The admitted policy never starts A at slot 0; assert the recorded
        # choice is a wait rather than merely trusting a schedulable flag.
        contract, executor = build_ap()
        first = executor.tick(('A',))
        self.assertIsNone(first.runner)
        self.assertEqual(executor.statuses[contract.stage_index[('A', 0)]], 'p')

    def test_receipt_retry_is_idempotent_and_spends_no_slot(self):
        contract, executor = build_ap()
        executor.tick(('A',))
        executor.tick(('P',))
        clock_after = executor.clock
        first = executor.completion_receipt('P', 0)
        second = executor.completion_receipt('P', 0)
        self.assertEqual(first, second)
        self.assertTrue(second['replayed'])
        self.assertEqual(executor.clock, clock_after)

    def test_out_of_domain_arrival_is_rejected_not_silently_dropped(self):
        contract, executor = build_ap()
        executor.tick(('A',))
        executor.tick(('P',))
        record = executor.tick(('INTRUDER',))   # slot 2
        self.assertEqual(record.runner, 'A:0')  # guaranteed work still runs
        self.assertTrue(any(
            item[1] == 'INTRUDER' and 'outside this resource contract' in item[2]
            for item in executor.rejected))
        # History is retained, not rewritten: three real slots still on record.
        self.assertEqual([r.slot for r in executor.trace], [0, 1, 2])
    def test_unarrived_request_cannot_start_early(self):
        contract, executor = build_ap()
        # P is not released until slot 1; at slot 0 only A is observable and
        # the policy waits. Force-checking startable options excludes P.
        from mesh_window.solver import _Game
        game = _Game(contract)
        startable = {stage.id for _, stage in
                     game._startable(('p', 'p'), frozenset({'A'}))}
        self.assertNotIn(('P', 0), startable)


class BorrowIsolationTests(unittest.TestCase):
    def test_isolation_refuses_optional_work_and_leaves_slot_empty(self):
        contract, executor = build_ap(mode='isolated')
        record = executor.tick(('A',), external_job={'job_id': 'B', 'bound': 1})
        self.assertIsNone(record.runner)
        self.assertTrue(any(item[1] == 'B' for item in executor.rejected))
        # A/P still meet every deadline afterwards.
        executor.tick(('P',))
        executor.run_to_horizon({})
        self.assertEqual(executor.receipts[('P', 0)], 1)
        self.assertEqual(executor.receipts[('A', 0)], 3)

    def test_borrow_lets_b_really_run_while_keeping_a_p_on_time(self):
        contract, executor = build_ap(mode='borrowable')
        first = executor.tick(('A',), external_job={'job_id': 'B', 'bound': 1})
        self.assertEqual(first.runner, 'borrow:B')
        executor.tick(('P',))
        executor.run_to_horizon({})
        # The optional tenant's work genuinely completed in slot 0, and the
        # guaranteed trace differs from the isolated one -- not a relabeling.
        self.assertEqual(executor.external_completed['B']['slots'], [0])
        self.assertEqual([r.runner for r in executor.trace],
                         ['borrow:B', 'P:0', 'A:0', 'A:0'])
        self.assertEqual(executor.receipts[('P', 0)], 1)
        self.assertEqual(executor.receipts[('A', 0)], 3)

    def test_two_slot_borrow_is_refused_without_fake_preemption(self):
        contract, executor = build_ap(mode='borrowable')
        # B would need slots 0 and 1, but P must own slot 1; borrowing is not
        # "start because the CPU looks idle". The job never starts.
        record = executor.tick(('A',), external_job={'job_id': 'B2', 'bound': 2})
        self.assertIsNone(record.runner)
        self.assertNotIn('B2', executor.external_completed)
        self.assertTrue(any(
            item[1] == 'B2' and 'break a hard promise' in item[2]
            for item in executor.rejected))
        # The policy falls back to the guaranteed wait, P still hits slot 1.
        p_record = executor.tick(('P',))
        self.assertEqual(p_record.runner, 'P:0')
        self.assertEqual(executor.receipts[('P', 0)], 1)

    def test_refused_borrow_falls_back_to_a_real_guaranteed_stage(self):
        # A contract where the borrow refusal at slot 0 leaves a guaranteed
        # stage runnable: the fallback must really execute it and record the
        # completion receipt rather than silently dropping the slot.
        contract = build_contract('fallback', 1, 3, [
            {'request_id': 'G', 'bounds': [1], 'release': 0, 'deadline': 3},
            {'request_id': 'L', 'bounds': [1], 'release': 1, 'deadline': 3},
        ])
        executor = ContractExecutor(contract, solve(contract), mode='borrowable')
        # A two-slot borrow cannot be promised, so G runs in slot 0 instead.
        record = executor.tick(('G',), external_job={'job_id': 'K', 'bound': 2})
        self.assertEqual(record.runner, 'G:0')
        self.assertEqual(record.completed, (('G', 0),))
        self.assertEqual(executor.receipts[('G', 0)], 0)
        self.assertTrue(any(item[1] == 'K' for item in executor.rejected))

    def test_running_borrow_cannot_be_preempted_by_later_request(self):
        # A multi-slot borrow that is provably safe runs non-preemptively and
        # cannot be interrupted once started.
        contract = build_contract('roomy', 1, 6, [
            {'request_id': 'A', 'bounds': [1], 'release': 3, 'deadline': 6},
        ])
        executor = ContractExecutor(contract, solve(contract), mode='borrowable')
        first = executor.tick((), external_job={'job_id': 'J', 'bound': 2})
        self.assertEqual(first.runner, 'borrow:J')
        second = executor.tick()
        self.assertEqual(second.runner, 'borrow:J')
        self.assertEqual(executor.external_completed['J']['slots'], [0, 1])


class PersistenceAndGenerationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = sqlite3.connect(str(pathlib.Path(self.temp.name) / 'state.sqlite'))
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.mesh = MeshBook(self.db)

    def _proxy_generation(self, generation):
        self.mesh.contract('prod', 1, True, {'http'}, 'restricted')
        self.mesh.template('orders', 1, 'prod', False, True, 'restricted')
        self.mesh.release('proxy', generation, {'http'},
                          None if generation == 1 else generation - 1, 'prod')

    def test_full_persisted_ap_run_with_retryable_receipts(self):
        self._proxy_generation(1)
        decision = self.mesh.register_resource_contract('ap', 1, 4, ap_requests())
        self.assertTrue(decision['admitted'])
        self.mesh.register_cost_profile('pod-1', 1, {'P': [1]})
        binding = self.mesh.bind_resource_guarantee('pod-1', 1, 'ap', 1)
        self.assertTrue(binding['active'])
        self.mesh.execution_tick('pod-1', 1, 'ap', 1, arrivals=('A',))
        self.mesh.execution_tick('pod-1', 1, 'ap', 1, arrivals=('P',))
        self.mesh.execution_tick('pod-1', 1, 'ap', 1)
        self.mesh.execution_tick('pod-1', 1, 'ap', 1)
        trace = self.mesh.execution_trace('pod-1', 1, 'ap', 1)
        self.assertEqual([row['runner'] for row in trace],
                         [None, 'P:0', 'A:0', 'A:0'])
        receipt = self.mesh.completion_receipt('pod-1', 1, 'ap', 1, 'P', 0)
        self.assertEqual(receipt['completed_at_slot'], 1)
        # Retrying the read returns the same real completion.
        self.assertEqual(
            self.mesh.completion_receipt('pod-1', 1, 'ap', 1, 'P', 0), receipt)

    def test_cost_profile_change_excludes_pod_but_preserves_old_work(self):
        self._proxy_generation(1)
        self.mesh.register_resource_contract('ap', 1, 4, ap_requests())
        # Generation 1 honors the one-slot P bound and gets an active guarantee.
        self.mesh.register_cost_profile('pod-1', 1, {'P': [1]})
        self.assertTrue(
            self.mesh.bind_resource_guarantee('pod-1', 1, 'ap', 1)['active'])
        # Old-generation work starts and produces a real receipt.
        self.mesh.execution_tick('pod-1', 1, 'ap', 1, arrivals=('A',))
        self.mesh.execution_tick('pod-1', 1, 'ap', 1, arrivals=('P',))
        old_receipt = self.mesh.completion_receipt('pod-1', 1, 'ap', 1, 'P', 0)
        self.assertEqual(old_receipt['completed_at_slot'], 1)

        # A new generation registers a two-slot profile that cannot satisfy
        # release 1 / deadline 2: the new guarantee binds inactive.
        self._proxy_generation(2)
        self.mesh.register_cost_profile('pod-1', 2, {'P': [2]})
        new_binding = self.mesh.bind_resource_guarantee('pod-1', 2, 'ap', 1)
        self.assertFalse(new_binding['active'])
        self.assertIn('registered 2', new_binding['reason'])
        # New requests under generation 2 have no execution promise.
        with self.assertRaises(ContractError):
            self.mesh.execution_tick('pod-1', 2, 'ap', 1, arrivals=('A',))
        # The old-generation receipt is untouched and still reports slot 1;
        # it is neither retroactively timed out nor marked finished early.
        self.assertEqual(
            self.mesh.completion_receipt('pod-1', 1, 'ap', 1, 'P', 0),
            old_receipt)

    def test_recovering_a_feasible_profile_restores_new_capacity(self):
        self._proxy_generation(1)
        self.mesh.register_resource_contract('ap', 1, 4, ap_requests())
        self.mesh.register_cost_profile('pod-1', 1, {'P': [1]})
        self.assertTrue(
            self.mesh.bind_resource_guarantee('pod-1', 1, 'ap', 1)['active'])
        self._proxy_generation(2)
        self.mesh.register_cost_profile('pod-1', 2, {'P': [2]})
        self.assertFalse(
            self.mesh.bind_resource_guarantee('pod-1', 2, 'ap', 1)['active'])
        # A further generation restores the feasible one-slot profile and can
        # re-establish an active guarantee for fresh requests.
        self._proxy_generation(3)
        self.mesh.register_cost_profile('pod-1', 3, {'P': [1]})
        recovered = self.mesh.bind_resource_guarantee('pod-1', 3, 'ap', 1)
        self.assertTrue(recovered['active'])
        record = self.mesh.execution_tick('pod-1', 3, 'ap', 1, arrivals=('A',))
        self.assertIsNone(record['runner'])


class CapacityConsumptionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = sqlite3.connect(str(pathlib.Path(self.temp.name) / 'state.sqlite'))
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.window = ServiceWindow(self.db)
        self.mesh = self.window.mesh
        self.mesh.contract('prod', 1, True, {'http'}, 'restricted')
        self.mesh.template('orders', 1, 'prod', False, True, 'restricted')
        self.mesh.release('proxy', 1, {'http'}, None, 'prod')
        self.window.promise('orders', 1, 1)

    def _published_pod(self, uid):
        self.mesh.receipt(uid, 'orders', 'proxy', 1, True, True)
        self.window.join('orders', uid, 'orders', 10)
        self.mesh.readiness(uid, True, True, False, 11)

    def test_legacy_ready_entry_unchanged_without_guarantee_requirement(self):
        self._published_pod('p1')
        current = self.window.current('orders')
        self.assertEqual(current['ready_count'], 1)
        self.assertTrue(current['continuous'])

    def test_pod_without_active_guarantee_is_excluded_from_current(self):
        self._published_pod('p1')
        self.mesh.register_resource_contract('ap', 1, 4, ap_requests())
        self.window.require_guarantee('orders', 'ap', 1, 1)
        # Published and handshaken, but no bound guarantee: capacity gone.
        current = self.window.current('orders')
        self.assertEqual(current['ready_count'], 0)
        self.assertFalse(current['continuous'])
        self.assertIn('execution guarantee', current['unready']['p1'])

    def test_active_guarantee_restores_capacity_and_blocks_after_regression(self):
        self._published_pod('p1')
        self.mesh.register_resource_contract('ap', 1, 4, ap_requests())
        self.window.require_guarantee('orders', 'ap', 1, 1)
        self.mesh.register_cost_profile('p1', 1, {'P': [1]})
        self.mesh.bind_resource_guarantee('p1', 1, 'ap', 1)
        self.assertEqual(self.window.current('orders')['ready_count'], 1)
        # The new generation's infeasible profile removes new-request capacity.
        self.mesh.release('proxy', 2, {'http'}, 1, 'prod')
        self.mesh.receipt('p1', 'orders', 'proxy', 2, True, True)
        self.mesh.readiness('p1', True, True, False, 12)
        self.mesh.register_cost_profile('p1', 2, {'P': [2]})
        self.mesh.bind_resource_guarantee('p1', 2, 'ap', 1)
        self.assertEqual(self.window.current('orders')['ready_count'], 0)
        self.assertFalse(self.window.current('orders')['continuous'])


if __name__ == '__main__':
    unittest.main()
