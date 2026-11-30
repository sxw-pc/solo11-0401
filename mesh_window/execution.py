"""Offline execution-time resource contracts and real tick execution.

A resource contract declares, for a bounded set of requests:

* request identity,
* stage precedence (implicitly ordered within a request; cross-request
  dependencies must form an acyclic graph),
* the per-stage execution upper bound (a stage that starts occupies its bound
  of consecutive slots and cannot be preempted),
* the release slot and the final hard deadline,

and up to two legal release arrangements. The runtime is never told which
arrangement is in force -- only which requests have already arrived.

The executor plays the deterministic online policy produced by
``mesh_window.solver`` on a real slot clock, records the actual runner of
every slot and one completion receipt per finished stage, rejects
out-of-domain arrivals, and never rewrites history.
"""

from dataclasses import dataclass, asdict

from .solver import solve, winnable


class ContractError(ValueError):
    """Raised for malformed contracts, breaches, and out-of-domain actions."""


@dataclass(frozen=True)
class Stage:
    request_id: str
    index: int
    bound: int
    deps: tuple  # tuple of (request_id, stage_index)
    owner: str   # 'app' or 'proxy'

    @property
    def id(self):
        return self.request_id, self.index


@dataclass(frozen=True)
class Request:
    request_id: str
    stages: tuple                 # tuple of Stage
    default_release: int | None   # None means the request may never arrive
    deadline: int


@dataclass(frozen=True)
class ResourceContract:
    contract_id: str
    version: int
    horizon: int
    requests: tuple               # tuple of Request
    arrangements: tuple           # tuple of dicts request_id -> release slot
    stage_order: tuple            # tuple of Stage, index position is canonical
    stage_index: dict             # (request_id, stage_index) -> position


def _build_contract(contract_id, version, horizon, requests_raw, arrangements):
    if horizon < 1 or horizon > 6:
        raise ContractError('horizon must be within 1..6 slots')
    if len(requests_raw) > 4:
        raise ContractError('at most four requests per contract')
    if not requests_raw:
        raise ContractError('contract must declare at least one request')
    if not arrangements:
        arrangements = ({},)
    if len(arrangements) > 2:
        raise ContractError('at most two legal release arrangements')
    if version < 1:
        raise ContractError('contract version must be positive')

    requests = []
    seen = set()
    for raw in requests_raw:
        rid = raw['request_id']
        if rid in seen:
            raise ContractError(f'duplicate request identity: {rid}')
        seen.add(rid)
        bounds = tuple(raw['bounds'])
        if not 1 <= len(bounds) <= 2:
            raise ContractError(f'request {rid} must declare one or two stages')
        if any(not 1 <= b <= 3 for b in bounds):
            raise ContractError(f'request {rid} stage bounds must be within 1..3 slots')
        deadline = raw['deadline']
        if not 1 <= deadline <= horizon:
            raise ContractError(f'request {rid} deadline outside horizon')
        release = raw.get('release')
        if release is not None and not 0 <= release < horizon:
            raise ContractError(f'request {rid} release outside horizon')
        owner = raw.get('owner', 'app')
        if owner not in ('app', 'proxy'):
            raise ContractError(f'request {rid} owner must be app or proxy')
        extra_deps = tuple(raw.get('deps', ()))
        # Simple form [['X',0], ...] attaches every prerequisite to the
        # request's first stage; explicit form {'stage': k, 'on': [...]}
        # targets a chosen stage. Both can appear in the same list.
        first_stage_deps = []
        targeted = {}
        for dep in extra_deps:
            if isinstance(dep, dict):
                targeted.setdefault(dep['stage'], []).extend(tuple(d) for d in dep['on'])
            else:
                first_stage_deps.append(tuple(dep))
        stages = []
        for i, bound in enumerate(bounds):
            deps = []
            if i > 0:
                deps.append((rid, i - 1))  # stages of one request run in order
            if i == 0:
                deps.extend(first_stage_deps)
            deps.extend(tuple(d) for d in targeted.get(i, ()))
            stages.append(Stage(rid, i, bound, tuple(deps), owner))
        requests.append(Request(rid, tuple(stages), release, deadline))

    stage_order = tuple(stage for request in requests for stage in request.stages)
    stage_index = {stage.id: pos for pos, stage in enumerate(stage_order)}

    # The dependency graph must be acyclic, across requests as well.
    visiting, done = set(), set()

    def visit(node):
        if node in done:
            return
        if node in visiting:
            raise ContractError(f'stage dependency cycle through {node}')
        visiting.add(node)
        for dep in stage_order[stage_index[node]].deps:
            if dep not in stage_index:
                raise ContractError(f'stage {node} depends on unknown stage {dep}')
            visit(dep)
        visiting.discard(node)
        done.add(node)

    for stage in stage_order:
        visit(stage.id)

    normalized = []
    for ai, overrides in enumerate(arrangements):
        if not isinstance(overrides, dict):
            raise ContractError('release arrangements map request ids to release slots')
        unknown = set(overrides) - seen
        if unknown:
            raise ContractError(f'arrangement {ai} releases unknown request: {sorted(unknown)}')
        plan = {}
        for request in requests:
            slot = overrides.get(request.request_id, request.default_release)
            if slot is None:
                continue  # contingent request that never arrives in this arrangement
            if not 0 <= slot < horizon:
                raise ContractError(f'arrangement {ai} release of {request.request_id} outside horizon')
            if slot >= request.deadline:
                raise ContractError(
                    f'arrangement {ai} releases {request.request_id} at {slot}, deadline {request.deadline}')
            plan[request.request_id] = slot
        normalized.append(plan)

    return ResourceContract(contract_id, version, horizon, tuple(requests),
                            tuple(normalized), stage_order, stage_index)


def build_contract(contract_id, version, horizon, requests_raw, arrangements=()):
    contract = _build_contract(contract_id, version, horizon, requests_raw, list(arrangements))
    # A total demand check is a cheap early rejection before solving.
    for ai, plan in enumerate(contract.arrangements):
        total = sum(
            stage.bound
            for request in contract.requests
            if request.request_id in plan
            for stage in request.stages
        )
        if total > horizon:
            raise ContractError(
                f'arrangement {ai} demands {total} bound slots on one CPU within horizon {horizon}')
    return contract


def release_of(contract, arrangement_index, request_id):
    return contract.arrangements[arrangement_index].get(request_id)


def arrived_set(contract, arrangement_index, t):
    """Requests observable at the start of slot t under one arrangement."""
    plan = contract.arrangements[arrangement_index]
    return frozenset(rid for rid, release in plan.items() if release < t)


def request_done(contract, request_id, statuses):
    request = next(r for r in contract.requests if r.request_id == request_id)
    return all(statuses[contract.stage_index[stage.id]] == 'd' for stage in request.stages)


@dataclass
class SlotRecord:
    slot: int
    runner: str | None               # 'request:stage', 'borrow:<id>', or None for an idle wait
    completed: tuple                 # (request_id, stage_index) receipts produced in this slot
    observed: frozenset
    belief: tuple                    # arrangement indices still consistent with observations


class ContractExecutor:
    """Real, append-only execution of an admitted contract on a slot clock."""

    def __init__(self, contract, policy=None, mode='isolated'):
        if mode not in ('isolated', 'borrowable'):
            raise ContractError('mode must be isolated or borrowable')
        self.contract = contract
        self.mode = mode
        self.policy = policy or solve(contract)
        if not self.policy.admitted:
            raise ContractError('cannot execute a contract with no winnable online policy')
        self.statuses = ['p'] * len(contract.stage_order)
        self.belief = frozenset(range(len(contract.arrangements)))
        self.observed = frozenset()
        self.clock = 0
        self.trace = []
        self.receipts = {}            # (request_id, stage_index) -> completion slot
        self.rejected = []            # (slot, request_id, reason), append-only history
        self.tick_rejected = []       # rejections produced by the current tick only
        self.external = {}            # job id -> {'bound','remaining','slots'}
        self.external_completed = {}  # job id -> {'slots':[...], 'completed': bool}

    # ------------------------------------------------------------------ state
    def snapshot(self):
        return {
            'statuses': list(self.statuses),
            'belief': sorted(self.belief),
            'observed': sorted(self.observed),
            'clock': self.clock,
            'trace': [dict(asdict(rec), observed=sorted(rec.observed),
                           belief=list(rec.belief))
                      for rec in self.trace],
            'receipts': {f'{k[0]}#{k[1]}': v for k, v in self.receipts.items()},
            'rejected': [list(item) for item in self.rejected],
            'tick_rejected': [list(item) for item in self.tick_rejected],
            'external': self.external,
            'external_completed': self.external_completed,
            'mode': self.mode,
        }

    @classmethod
    def restore(cls, contract, snapshot, policy=None):
        executor = cls.__new__(cls)
        executor.contract = contract
        executor.mode = snapshot['mode']
        executor.policy = policy or solve(contract)
        executor.statuses = list(snapshot['statuses'])
        executor.belief = frozenset(snapshot['belief'])
        executor.observed = frozenset(snapshot['observed'])
        executor.clock = snapshot['clock']
        executor.trace = [
            SlotRecord(rec['slot'], rec['runner'], tuple(rec['completed']),
                       frozenset(rec['observed']), tuple(rec['belief']))
            for rec in snapshot['trace']
        ]
        receipts = {(k.split('#')[0], int(k.split('#')[1])): v
                    for k, v in snapshot['receipts'].items()}
        executor.receipts = receipts
        executor.rejected = [tuple(item) for item in snapshot['rejected']]
        executor.tick_rejected = [tuple(item) for item in snapshot.get('tick_rejected', ())]
        executor.external = snapshot['external']
        executor.external_completed = snapshot['external_completed']
        return executor

    # --------------------------------------------------------------- arrivals
    def _admit_arrivals(self, arrivals, t):
        """Out-of-domain arrivals are rejected, never silently dropped."""
        arrivals = tuple(arrivals)
        if len(arrivals) != len(set(arrivals)):
            raise ContractError('duplicate arrival within one slot')
        valid = set()
        known = {r.request_id for r in self.contract.requests}
        for rid in arrivals:
            if rid not in known:
                self.tick_rejected.append((t, rid, 'request is outside this resource contract'))
                continue
            if rid in self.observed:
                raise ContractError(f'request {rid} cannot arrive twice')
            # Plausible under at least one still-live arrangement, at t.
            live = {ai for ai in self.belief
                    if release_of(self.contract, ai, rid) == t}
            if not live:
                self.tick_rejected.append((t, rid,
                                           'arrival matches no legal release arrangement at this slot'))
                continue
            valid.add(rid)
        return frozenset(valid)

    # ------------------------------------------------------------ one real tick
    def tick(self, arrivals=(), external_job=None):
        """Execute slot ``clock`` and return its persisted SlotRecord.

        The slot clock is monotonic and append-only: a tick always consumes
        exactly the next slot. Transport-level retries are deduplicated one
        layer up (the mesh event log), where replaying an identical event
        returns the stored record without a second tick.
        """
        arrivals = tuple(arrivals)
        t = self.clock
        if t >= self.contract.horizon:
            raise ContractError('tick beyond contract horizon')

        self.tick_rejected = []
        prefix_observed = self.observed
        valid = self._admit_arrivals(arrivals, t)
        observed = prefix_observed | valid
        # Belief only narrows, never widens: an arrangement survives exactly
        # when every request it has released by the end of slot t is among the
        # observed arrivals. Contingent requests it never releases stay absent.
        # Rejected (out-of-domain) arrivals never enter `observed`, so they
        # cannot resurrect an arrangement already ruled out by an earlier slot.
        def arrivals_through(ai):
            return {rid for rid, release in self.contract.arrangements[ai].items()
                    if release <= t}
        belief = frozenset(ai for ai in self.belief
                           if arrivals_through(ai) <= set(observed))
        if not belief:
            raise ContractError('observed arrivals match no legal release arrangement; guarantee void')

        completed = []
        running = next((i for i, s in enumerate(self.statuses) if isinstance(s, int)), None)
        runner = None

        if running is not None:
            # Non-preemptive continuation; an external job request is refused.
            if external_job is not None:
                self.tick_rejected.append((t, external_job['job_id'],
                                           'guaranteed stage running; external work cannot preempt'))
            runner, self.statuses, done = self._advance(running, self.statuses, t)
            completed.extend(done)
        elif self.external:
            # A borrowed job already owns the CPU until its bound is consumed.
            if external_job is not None:
                self.tick_rejected.append((t, external_job['job_id'],
                                           'borrowed work running; external work cannot preempt'))
            runner = self._run_external(next(iter(self.external)), t)
        elif self.mode == 'isolated' or external_job is None:
            if external_job is not None and self.mode == 'isolated':
                self.tick_rejected.append((t, external_job['job_id'],
                                           'isolation contract refuses non-guaranteed work'))
            # Choice is keyed by the prefix observed before this slot; the
            # solver itself folds slot-t arrivals into the startable set.
            action = self.policy.choose(t, tuple(self.statuses), prefix_observed)
            if action is None:
                runner = None  # an explicit, necessary wait
            else:
                pos = self.contract.stage_index[action]
                runner, self.statuses, done = self._advance(pos, self.statuses, t)
                completed.extend(done)
        else:
            runner, borrowed_done = self._start_external(
                external_job, t, prefix_observed, belief)
            completed.extend(borrowed_done)

        record = SlotRecord(t, runner, tuple(completed), observed, tuple(sorted(belief)))
        # Deadline d means completion by the end of slot d-1: after running
        # slot t, a request is late when d <= t+1 and it is still unfinished.
        for request in self.contract.requests:
            if request.request_id in observed and request.deadline <= t + 1 \
                    and not request_done(self.contract, request.request_id, self.statuses):
                self._commit(record, belief)
                raise ContractError(
                    f'hard deadline {request.deadline} missed for {request.request_id} at slot {t}')
        self._commit(record, belief)
        return record
    def _commit(self, record, belief):
        self.observed = record.observed
        self.belief = belief
        self.trace.append(record)
        self.rejected.extend(self.tick_rejected)
        self.clock = record.slot + 1

    def _advance(self, pos, statuses, t):
        stage = self.contract.stage_order[pos]
        statuses = list(statuses)
        current = statuses[pos]
        if isinstance(current, int):
            # Continuing a running stage: consume one remaining slot.
            statuses[pos] = current - 1
        else:
            # Fresh start: the stage owns its bound of consecutive slots.
            statuses[pos] = stage.bound - 1
        done = []
        if statuses[pos] == 0:
            statuses[pos] = 'd'
            done.append(stage.id)
            self.receipts[stage.id] = t
        return f'{stage.request_id}:{stage.index}', statuses, done

    def _start_external(self, spec, t, prefix_observed, belief):
        job_id = spec['job_id']
        bound = spec['bound']
        if not isinstance(bound, int) or bound < 1:
            raise ContractError('external job needs a positive integer bound')
        if job_id in self.external or job_id in self.external_completed:
            raise ContractError(f'external job {job_id} already submitted')
        # Borrowing is not "the CPU is idle so start anything": prove that the
        # hard promises stay winnable while this job blocks every one of its
        # bound slots, under every arrangement still plausible.
        if not winnable(self.contract, t + bound, tuple(self.statuses), belief):
            self.tick_rejected.append((t, job_id,
                                       'borrow would break a hard promise; refusing without starting'))
            action = self.policy.choose(t, tuple(self.statuses), prefix_observed)
            if action is None:
                return None, ()
            pos = self.contract.stage_index[action]
            runner, self.statuses, done = self._advance(pos, self.statuses, t)
            return runner, done
        self.external[job_id] = {'bound': bound, 'remaining': bound, 'slots': []}
        return self._run_external(job_id, t), ()

    def _run_external(self, job_id, t):
        job = self.external[job_id]
        job['remaining'] -= 1
        job['slots'].append(t)
        runner = f'borrow:{job_id}'
        if job['remaining'] == 0:
            self.external_completed[job_id] = {'slots': job['slots'], 'completed': True}
            del self.external[job_id]
        return runner

    # ------------------------------------------------------------------ output
    def completion_receipt(self, request_id, stage_index):
        """Idempotent read of a completion receipt; never spends a slot."""
        key = (request_id, stage_index)
        if key not in self.receipts:
            raise ContractError(f'no completion receipt for {request_id} stage {stage_index}')
        return {'request_id': request_id, 'stage': stage_index,
                'completed_at_slot': self.receipts[key], 'replayed': True}

    def slot_trace(self):
        return [{'slot': rec.slot, 'runner': rec.runner,
                 'completed': list(rec.completed),
                 'observed': sorted(rec.observed), 'belief': list(rec.belief)}
                for rec in self.trace]

    def run_to_horizon(self, arrival_plan):
        """Drive every slot from an explicit per-slot arrival table."""
        for t in range(self.clock, self.contract.horizon):
            self.tick(tuple(arrival_plan.get(t, ())))
        return self.slot_trace()
