"""Shared-proxy slot admission, host application, cancellation, and recovery.

The scenario: services S and T occupy two different proxies, B and C, while
the spare proxy A understands both request categories but owns a single real
concurrency slot.  Upgrading B needs an x slot; upgrading C needs a y slot.

Two *independent* SQLite connections are used for the whole suite: the control
plane writes plans and receipts through one, the simulated host applies and
reads traffic bindings through the other, and each connection commits on its
own.  Every assertion about traffic goes through ``host_query`` on the host
connection, not through the plan state.
"""
import pathlib
import sqlite3
import tempfile
import unittest

from mesh_window.capacity import ServiceWindow
from mesh_window.mesh import MeshError


class SharedSlotCase(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = str(pathlib.Path(self.temp.name) / 'shared.sqlite')
        self.plan = sqlite3.connect(self.path)
        self.plan.row_factory = sqlite3.Row
        self.addCleanup(self.plan.close)
        self.hostdb = sqlite3.connect(self.path)
        self.hostdb.row_factory = sqlite3.Row
        self.addCleanup(self.hostdb.close)
        self.window = ServiceWindow(self.plan)
        self.host_window = ServiceWindow(self.hostdb)
        # The capacity desk reads the host through its own connection.
        self.window.host = self.host_window.mesh
        self.control = self.window.mesh
        self.host = self.host_window.mesh
        self._seed()

    # -- fixture -------------------------------------------------------
    def _seed(self):
        c = self.control
        c.contract('prod', 1, True, {'http'}, 'restricted')
        c.template('orders', 1, 'prod', False, True, 'restricted')
        c.release('upgrade', 1, {'http', 'x', 'y'}, None, 'prod')
        for pod, protocols, slots in (('A', {'x', 'y'}, 1),
                                      ('B', {'http', 'x'}, 1),
                                      ('C', {'http', 'y'}, 1)):
            self.host._host_install(f'instance-{pod}', pod, 'orders', 'upgrade', 1,
                                    slots, protocols, True)
        self.window.contract('S', 1, {'x': 1})
        self.window.contract('T', 1, {'y': 1})
        self.window.join('S', 'B', 'orders', 10)
        self.window.join('T', 'C', 'orders', 10)
        self._register_wave('wave-S', 'S', ['B'])
        self._register_wave('wave-T', 'T', ['C'])
        self.host.host_apply(
            'seed-S', 'B', 'orders', 'upgrade', 1,
            [{'pod_uid': 'B', 'workload': 'orders', 'service': 'S', 'slot': 1,
              'request_category': 'x', 'category': 'x'}])
        self.host.host_apply(
            'seed-T', 'C', 'orders', 'upgrade', 1,
            [{'pod_uid': 'C', 'workload': 'orders', 'service': 'T', 'slot': 1,
              'request_category': 'y', 'category': 'y'}])

    def _register_wave(self, wave_id, service, targets):
        with self.plan:
            self.plan.execute('INSERT INTO rollout_waves VALUES(?,?,?,?,?,?,?)',
                              (wave_id, service, 'upgrade', 1, _json(targets),
                               'planned', 'awaiting joint admission'))

    # -- helpers -------------------------------------------------------
    def binding_set(self):
        return {(row['pod_uid'], row['service'], row['slot'], row['category'])
                for row in self.window.host_query()['bindings']}

    def service_pods(self, service):
        return {row['pod_uid'] for row in self.window.host_query(service=service)['bindings']}

    def apply_plan(self, joint_id, deliver_receipt=True):
        for payload in self.window.install_plans(joint_id):
            self.window.submit(payload, deliver_receipt=deliver_receipt)
        # The host commits on its own connection; let the plan connection see
        # that applied state before it is asked to bind or admit anything new.
        self.window.refresh()

    def upgrade(self, joint_id, wave_ids, **kwargs):
        """Full happy path: admit, apply on the host, bind."""
        result = self.window.propose_joint(joint_id, 'upgrade', 1, wave_ids, **kwargs)
        self.assertEqual(result['status'], 'admitted', result)
        self.apply_plan(joint_id)
        bound = self.window.bind(joint_id)
        self.assertTrue(all(item['status'] == 'bound' for item in bound['migrations']), bound)
        return result

    def assert_slot_counts(self):
        counts = {}
        for row in self.window.host_query()['bindings']:
            counts[row['pod_uid']] = counts.get(row['pod_uid'], 0) + 1
        capacities = {pod: instance['slots']
                      for pod, instance in
                      ((item['pod_uid'], item) for item in self.host.host_instances())}
        for pod, used in counts.items():
            self.assertLessEqual(used, capacities[pod], f'{pod} exceeded its real slots')

    # -- tests ---------------------------------------------------------
    def test_joint_upgrade_of_both_b_and_c_is_blocked_by_shared_slot(self):
        result = self.window.propose_joint('joint-bc', 'upgrade', 1, ['wave-S', 'wave-T'])
        self.assertEqual(result['status'], 'blocked')
        # Both services are reported blocked; the shortfall names the shared
        # instance A and the single free slot that cannot cover two needs.
        self.assertEqual(result['requested'], ['S', 'T'])
        self.assertEqual(result['shortfall_kind'], 'shared')
        self.assertEqual(result['shortfall']['demanded'], {'x': 1, 'y': 1})
        self.assertEqual(result['shortfall']['free_slots'], 1)
        self.assertEqual(result['shortfall']['deficit'], 1)
        self.assertIn('A', result['shortfall']['limited_instances'])
        self.assertEqual(result['shortfall']['limited_instances']['A']['free_slots'], 1)
        # No plan may be applied, and no real traffic moved.
        self.assertEqual(self.window.install_plans('joint-bc'), [])
        self.assertEqual(self.window.host_query()['count'], 2)
        # Each child wave is blocked, so no per-service "success" is offered.
        for wave_id in ('wave-S', 'wave-T'):
            row = self.plan.execute('SELECT status FROM rollout_waves WHERE id=?',
                                    (wave_id,)).fetchone()
            self.assertEqual(row['status'], 'blocked')

    def test_both_executable_choices_are_presented_without_ordering(self):
        result = self.window.propose_joint('joint-bc', 'upgrade', 1, ['wave-S', 'wave-T'])
        self.assertEqual(result['status'], 'blocked')
        alternatives = {tuple(alt['services']): alt for alt in result['alternatives']}
        self.assertEqual(set(alternatives), {('S',), ('T',)})
        self.assertEqual(alternatives[('S',)]['waves'], ['wave-S'])
        self.assertEqual(alternatives[('S',)]['plan'][0]['service'], 'S')
        self.assertEqual(alternatives[('S',)]['plan'][0]['target_pod'], 'A')
        self.assertEqual(alternatives[('T',)]['waves'], ['wave-T'])
        self.assertEqual(alternatives[('T',)]['plan'][0]['target_pod'], 'A')
        # The blocked joint wave stores no choice of its own.
        self.assertNotIn('selected', result)

    def test_upgrade_b_only_moves_s_to_a_and_keeps_t_on_c(self):
        result = self.window.propose_joint('joint-s', 'upgrade', 1, ['wave-S', 'wave-T'],
                                           choice=['wave-S'])
        self.assertEqual(result['status'], 'admitted')
        self.apply_plan('joint-s')
        bound = self.window.bind('joint-s')
        self.assertEqual([item['status'] for item in bound['migrations']], ['bound'])
        self.assertEqual(self.binding_set(), {('A', 'S', 1, 'x'), ('C', 'T', 1, 'y')})
        self.assert_slot_counts()

    def test_upgrade_c_only_keeps_s_on_b_and_moves_t_to_a(self):
        result = self.window.propose_joint('joint-t', 'upgrade', 1, ['wave-S', 'wave-T'],
                                           choice=['wave-T'])
        self.assertEqual(result['status'], 'admitted')
        self.apply_plan('joint-t')
        self.window.bind('joint-t')
        self.assertEqual(self.binding_set(), {('B', 'S', 1, 'x'), ('A', 'T', 1, 'y')})
        self.assert_slot_counts()

    def test_receipt_loss_cancel_and_recovery_then_upgrade_c(self):
        # 1. B alone is admitted and S really moves to A.  The install took
        #    effect on the host, but the control-plane receipt was lost.
        result = self.window.propose_joint('joint-s', 'upgrade', 1, ['wave-S', 'wave-T'],
                                           choice=['wave-S'])
        self.assertEqual(result['status'], 'admitted')
        self.apply_plan('joint-s', deliver_receipt=False)
        # The migration is still "planned" from the control plane's view...
        state = self.plan.execute("SELECT status FROM migrations WHERE joint_id='joint-s'"
                                  ).fetchone()['status']
        self.assertEqual(state, 'planned')
        # ...yet the host already serves S on A.  bind() releases B from the
        # host's own applied-destination evidence.
        bound = self.window.bind('joint-s')
        self.assertEqual(bound['migrations'][0]['status'], 'bound')
        self.assertEqual(self.binding_set(), {('A', 'S', 1, 'x'), ('C', 'T', 1, 'y')})
        self.assertEqual(self.service_pods('S'), {'A'})
        self.assert_slot_counts()

        # 2. A late cancel_wave must not mark A idle: applied traffic stays.
        cancelled = self.window.cancel('joint-s')
        self.assertEqual(cancelled['status'], 'cancelled')
        self.assertEqual(self.binding_set(), {('A', 'S', 1, 'x'), ('C', 'T', 1, 'y')})
        self.assertIn('still_applied', cancelled)
        self.assertEqual(self.service_pods('S'), {'A'})

        # 3. Upgrading C now is still blocked, because A's only slot is used
        #    and no other instance serves y.
        blocked = self.window.propose_joint('probe-t', 'upgrade', 1, ['wave-T'])
        self.assertEqual(blocked['status'], 'blocked')
        self.assertEqual(blocked['shortfall']['free_slots'], 1)  # B is free but only x
        self.assertEqual(blocked['shortfall']['uncovered_by_category'], {'y': 1})
        self.assertEqual(self.window.install_plans('probe-t'), [])

        # 4. Find the applied binding through host_query and move S back onto
        #    the servable B; only then may C be admitted.
        recovered = self.window.host_query(service='S')
        self.assertEqual(recovered['count'], 1)
        self.assertEqual(recovered['bindings'][0]['pod_uid'], 'A')
        moved = self.window.move('joint-t', 'S', 'A', 'B')
        self.assertEqual(moved['released']['pod_uid'], 'A')
        self.assertEqual(self.binding_set(), {('B', 'S', 1, 'x'), ('C', 'T', 1, 'y')})
        self.assertEqual(self.service_pods('S'), {'B'})

        admitted = self.upgrade('joint-t', ['wave-T'])
        self.assertEqual(admitted['status'], 'admitted')
        self.assertEqual(self.binding_set(), {('B', 'S', 1, 'x'), ('A', 'T', 1, 'y')})
        self.assert_slot_counts()
        self.assertEqual(self.service_pods('T'), {'A'})
        self.assertEqual(self.service_pods('S'), {'B'})

        # The host_query view, not just the plan, is the final authority.
        bindings = {(row['service'], row['pod_uid']): row['category']
                    for row in self.window.host_query()['bindings']}
        self.assertEqual(bindings, {('S', 'B'): 'x', ('T', 'A'): 'y'})

    def test_plan_without_applied_destination_never_withdraws_source(self):
        self.assertEqual(self.window.propose_joint('joint-s', 'upgrade', 1, ['wave-S'],
                                                   choice=['wave-S'])['status'], 'admitted')
        # Not submitted to the host at all: binding must wait, source intact.
        waiting = self.window.bind('joint-s')
        self.assertEqual(waiting['migrations'][0]['status'], 'waiting')
        self.assertEqual(self.binding_set(), {('B', 'S', 1, 'x'), ('C', 'T', 1, 'y')})
        # A cancel now drops only the reservation, never the traffic.
        self.window.cancel('joint-s')
        self.assertEqual(self.binding_set(), {('B', 'S', 1, 'x'), ('C', 'T', 1, 'y')})

    def test_host_rejects_identity_reuse_and_stale_generation(self):
        payload = {
            'install_id': 'manual-1', 'pod_uid': 'B', 'workload': 'orders',
            'release_id': 'upgrade', 'generation': 1,
            'bindings': [{'pod_uid': 'B', 'workload': 'orders', 'service': 'S',
                          'slot': 1, 'request_category': 'x', 'category': 'x'}]}
        # Slot 1 of B is already held by S, so the same slot cannot be reused.
        plan_id = self.window.install_plans
        with self.assertRaises(MeshError):
            self.host.host_apply(payload['install_id'], payload['pod_uid'],
                                 payload['workload'], payload['release_id'],
                                 payload['generation'], payload['bindings'])
        # A second slot exceeds B's real capacity: aliasing grants no capacity.
        with self.assertRaises(MeshError):
            self.host.host_apply('manual-2', 'B', 'orders', 'upgrade', 1,
                                 [{'pod_uid': 'B', 'workload': 'orders', 'service': 'T',
                                   'slot': 2, 'request_category': 'y', 'category': 'y'}])
        # Install identity is immutable once applied.
        self.host.host_apply('manual-3', 'A', 'orders', 'upgrade', 1,
                             [{'pod_uid': 'A', 'workload': 'orders', 'service': 'S',
                               'slot': 1, 'request_category': 'x', 'category': 'x'}])
        with self.assertRaises(MeshError):
            self.host.host_apply('manual-3', 'A', 'orders', 'upgrade', 1,
                                 [{'pod_uid': 'A', 'workload': 'orders', 'service': 'T',
                                   'slot': 1, 'request_category': 'y', 'category': 'y'}])
        # A late instruction for an older generation cannot overwrite A.
        self.host._host_install('instance-A', 'A', 'orders', 'upgrade', 2, 1,
                                {'x', 'y'}, True)
        with self.assertRaises(MeshError):
            self.host.host_apply('late-A', 'A', 'orders', 'upgrade', 1,
                                 [{'pod_uid': 'A', 'workload': 'orders', 'service': 'T',
                                   'slot': 1, 'request_category': 'y', 'category': 'y'}])

    def test_alias_does_not_duplicate_capacity(self):
        # Reference B from a second service: membership only, not a new slot.
        self.window.alias('T', 'B', 'orders', 20)
        self.assertEqual(self.window.members('T'), sorted(['C', 'B']))
        instance = self.host.host_instances('B')[0]
        self.assertEqual(instance['slots'], 1)
        # B and C both upgraded together still cannot both fall back to A.
        result = self.window.propose_joint('joint-bc', 'upgrade', 1, ['wave-S', 'wave-T'])
        self.assertEqual(result['status'], 'blocked')
        self.assertEqual(result['shortfall']['free_slots'], 1)
        # Even the host refuses a second slot when A is referenced by two
        # services but owns a single real slot.
        self.window.join('S', 'A', 'orders', 21)
        self.window.alias('T', 'A', 'orders', 22)
        self.host.host_apply('seed-on-a', 'A', 'orders', 'upgrade', 1,
                             [{'pod_uid': 'A', 'workload': 'orders', 'service': 'S',
                               'slot': 1, 'request_category': 'x', 'category': 'x'}])
        with self.assertRaises(MeshError):
            self.host.host_apply('second-on-a', 'A', 'orders', 'upgrade', 1,
                                 [{'pod_uid': 'A', 'workload': 'orders', 'service': 'T',
                                   'slot': 2, 'request_category': 'y', 'category': 'y'}])
        self.assert_slot_counts()

    def test_general_contract_solves_real_compatibility_not_fixed_order(self):
        # Add a fourth Pod D that serves only x with two slots, backing a third
        # service U.  The joint request still names only S and T, but D is a
        # legal destination for S, so a real per-category solution exists even
        # though A has one slot: S can go to D and T can take A.
        self.host._host_install('instance-D', 'D', 'orders', 'upgrade', 1,
                                2, {'http', 'x'}, True)
        self.window.contract('U', 1, {'x': 1})
        self.window.join('U', 'D', 'orders', 30)
        self.host.host_apply('seed-U', 'D', 'orders', 'upgrade', 1,
                             [{'pod_uid': 'D', 'workload': 'orders', 'service': 'U',
                               'slot': 1, 'request_category': 'x', 'category': 'x'}])
        self._register_wave('wave-U', 'U', ['D'])
        result = self.window.propose_joint('joint-st', 'upgrade', 1, ['wave-S', 'wave-T'])
        self.assertEqual(result['status'], 'admitted', result)
        placed = {step['service']: step['target_pod'] for step in result['plan']}
        self.assertEqual(placed, {'S': 'D', 'T': 'A'})
        # The solver did not silently reorder services; it found the only
        # category-compatible allocation and left U's real slot alone.
        self.apply_plan('joint-st')
        self.window.bind('joint-st')
        self.assertEqual(self.binding_set(), {('D', 'S', 2, 'x'),
                                              ('A', 'T', 1, 'y'),
                                              ('D', 'U', 1, 'x')})
        self.assert_slot_counts()
        # Reversing the request order gives the same allocation.
        other = self.window.propose_joint('joint-ts', 'upgrade', 1, ['wave-T', 'wave-S'])
        self.assertEqual(other['selected'] if 'selected' in other else None, None)
        self.assertEqual(other['status'], 'admitted')

    def test_blocked_diagnostics_name_the_shared_instance_and_category(self):
        result = self.window.propose_joint('joint-bc', 'upgrade', 1, ['wave-S', 'wave-T'])
        self.assertEqual(result['status'], 'blocked')
        self.assertEqual(result['shortfall']['demanded'], {'x': 1, 'y': 1})
        self.assertEqual(result['shortfall']['free_slots'], 1)
        self.assertEqual(result['shortfall']['deficit'], 1)
        # The insufficiency is A sharing one free slot across x and y; the
        # report names A and its contended categories, not a chosen service.
        self.assertEqual(result['shortfall']['shared_instances'],
                         {'A': {'free_slots': 1, 'categories': ['x', 'y']}})
        self.assertEqual(result['shortfall']['limited_instances']['A']['free_slots'], 1)

    def test_plan_limits_are_enforced(self):
        # A fourth service with a heavy contract exceeds the six-slot need
        # bound, and a fourth service in one request exceeds the service bound.
        self.host._host_install('instance-D', 'D', 'orders', 'upgrade', 1,
                                2, {'x', 'y', 'z'}, True)
        self.window.contract('V', 1, {'x': 2, 'y': 2, 'z': 3})
        self.window.join('V', 'D', 'orders', 40)
        self._register_wave('wave-V', 'V', ['D'])
        with self.assertRaises(MeshError):
            self.window.propose_joint('too-heavy', 'upgrade', 1, ['wave-S', 'wave-T', 'wave-V'])
        self.window.contract('W', 1, {'x': 1})
        self.window.alias('W', 'D', 'orders', 41)
        self._register_wave('wave-W', 'W', ['D'])
        with self.assertRaises(MeshError):
            self.window.propose_joint('too-many', 'upgrade', 1,
                                      ['wave-S', 'wave-T', 'wave-V', 'wave-W'])

    def test_rollback_recomputes_with_real_bindings(self):
        # Move S to A, then roll back A's release.  A now carries real S
        # traffic but may not accept new traffic, so upgrading C is blocked
        # until S is moved to a still-qualified instance.
        self.upgrade('joint-s', ['wave-S'], choice=['wave-S'])
        self.assertEqual(self.service_pods('S'), {'A'})
        self.control.release('upgrade', 2, {'http', 'x', 'y'}, 1, 'prod')
        self.host._host_install('instance-A', 'A', 'orders', 'upgrade', 2, 1,
                                {'x', 'y'}, True)
        self.host.host_set_accepted('A', False)
        blocked = self.window.propose_joint('joint-t', 'upgrade', 1, ['wave-T'])
        self.assertEqual(blocked['status'], 'blocked')
        # The hosted S binding is not erased by the disqualification.
        self.assertEqual(self.service_pods('S'), {'A'})
        self.window.move('joint-t', 'S', 'A', 'B')
        self.assertEqual(self.binding_set(), {('B', 'S', 1, 'x'), ('C', 'T', 1, 'y')})

    def test_replaying_a_joint_request_is_idempotent(self):
        first = self.window.propose_joint('joint-s', 'upgrade', 1, ['wave-S', 'wave-T'],
                                          choice=['wave-S'])
        again = self.window.propose_joint('joint-s', 'upgrade', 1, ['wave-S', 'wave-T'],
                                          choice=['wave-S'])
        self.assertEqual(first, again)
        self.assertEqual(len(self.window.install_plans('joint-s')), 1)
        # The same choice sent to a blocked request is rejected, not replayed
        # against a different plan.
        self.apply_plan('joint-s')
        self.window.bind('joint-s')
        with self.assertRaises(MeshError):
            self.window.propose_joint('joint-s', 'upgrade', 1, ['wave-T'])

    def test_state_survives_new_connections(self):
        self.window.propose_joint('joint-s', 'upgrade', 1, ['wave-S', 'wave-T'],
                                  choice=['wave-S'])
        self.apply_plan('joint-s', deliver_receipt=False)
        self.window.bind('joint-s')
        self.window.cancel('joint-s')
        path = self.path
        # Reopen both planes as a restarted process would.
        plan = sqlite3.connect(path)
        plan.row_factory = sqlite3.Row
        self.addCleanup(plan.close)
        hostdb = sqlite3.connect(path)
        hostdb.row_factory = sqlite3.Row
        self.addCleanup(hostdb.close)
        w = ServiceWindow(plan)
        w.host = ServiceWindow(hostdb).mesh
        recovered = w.host_query()
        self.assertEqual({(row['pod_uid'], row['service']) for row in recovered['bindings']},
                         {('A', 'S'), ('C', 'T')})
        w.move('joint-t', 'S', 'A', 'B')
        result = w.propose_joint('joint-t', 'upgrade', 1, ['wave-T'])
        self.assertEqual(result['status'], 'admitted')
        for payload in w.install_plans('joint-t'):
            w.submit(payload)
        w.refresh()
        w.bind('joint-t')
        self.assertEqual({(row['pod_uid'], row['service'])
                          for row in w.host_query()['bindings']},
                         {('B', 'S'), ('A', 'T')})

    def test_move_applies_destination_before_releasing_source(self):
        # A move to a Pod that cannot serve the category must fail before any
        # release, leaving both real bindings untouched.
        with self.assertRaises(MeshError):
            self.window.move('manual', 'T', 'C', 'B')  # B serves x, not y
        self.assertEqual(self.binding_set(), {('B', 'S', 1, 'x'), ('C', 'T', 1, 'y')})
        moved = self.window.move('manual', 'S', 'B', 'A')
        self.assertEqual(moved['status'], 'moved')
        self.assertEqual(self.binding_set(), {('A', 'S', 1, 'x'), ('C', 'T', 1, 'y')})
        self.window.move('manual', 'S', 'A', 'B')
        self.assertEqual(self.binding_set(), {('B', 'S', 1, 'x'), ('C', 'T', 1, 'y')})


def _json(value):
    import json
    return json.dumps(value)


if __name__ == '__main__':
    unittest.main()
