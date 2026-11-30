"""Finite-state belief solver for offline execution-time resource contracts.

Model: one CPU, non-preemptive stages, a fixed finite horizon (six slots).
A stage, once started, occupies its registered upper bound of consecutive
slots. The runtime never learns the name of the release arrangement in
effect; it only observes which requests have arrived. A contract is admitted
only when ONE deterministic online policy meets every hard deadline under
EVERY legal release arrangement. Finding one lucky schedule per arrangement
is not enough: at a shared observed prefix the policy must take one action
that stays winnable for every arrangement still consistent with the prefix.

Timing convention: a request released at slot ``t`` is observable when the
decision for slot ``t`` is made. Slots are half-open intervals: a request
with deadline ``d`` must finish by the end of slot ``d - 1``, so entering
slot ``d`` with it still unfinished is a miss and the late test at slot ``t``
is ``deadline <= t``.

Everything here is a pure function of the contract; there is no clock, no
cgroup, and no scheduler integration.
"""


class _Game:
    """Backward induction over (time, stage state, belief, observation)."""

    def __init__(self, contract):
        from .execution import arrived_set, release_of, request_done
        self.contract = contract
        self._arrived_set = arrived_set
        self._release_of = release_of
        self._request_done = request_done
        self.choices = {}
        self.memo = {}

    def _startable(self, statuses, observed):
        c = self.contract
        out = []
        for pos, stage in enumerate(c.stage_order):
            if statuses[pos] != 'p':
                continue
            if stage.request_id not in observed:
                continue
            if all(statuses[c.stage_index[dep]] == 'd' for dep in stage.deps):
                out.append((pos, stage))
        return out

    @staticmethod
    def _after_slot(statuses, pos, bound):
        nxt = list(statuses)
        current = nxt[pos]
        if isinstance(current, int):
            # A running stage stores its remaining slot count.
            nxt[pos] = 'd' if current == 1 else current - 1
        else:
            # Starting fresh: it occupies `bound` consecutive slots.
            nxt[pos] = 'd' if bound == 1 else bound - 1
        return tuple(nxt)

    def _observe(self, arrangement_index, t, observed_so_far):
        """Observation at the start of slot t+1 under one arrangement."""
        c = self.contract
        return frozenset(observed_so_far) | {
            rid for rid, release in c.arrangements[arrangement_index].items()
            if release == t}

    def _advance_belief(self, t, nxt, belief, observed):
        """Apply one slot's outcome, grouping arrangements by next observation.

        Arrangements that now observe the same arrival prefix stay grouped in
        ONE recursive call: their shared prefix still constrains them to one
        common action. Only genuinely different observations split the belief.
        """
        groups = {}
        for ai in belief:
            next_obs = self._observe(ai, t, observed)
            groups.setdefault(next_obs, []).append(ai)
        return all(self.win(t + 1, nxt, frozenset(members), next_obs)
                   for next_obs, members in groups.items())

    def win(self, t, statuses, belief, observed):
        """Winnable at the start of slot t for every arrangement in belief."""
        observed = frozenset(observed)
        belief = frozenset(belief)
        statuses = tuple(statuses)
        key = (t, statuses, belief, observed)
        if key in self.memo:
            return self.memo[key]
        c = self.contract

        # Deadline d means completion by the end of slot d-1: entering slot
        # t == d with an observed request still unfinished is already a miss.
        for request in c.requests:
            if request.request_id in observed and request.deadline <= t \
                    and not self._request_done(c, request.request_id, statuses):
                self.memo[key] = False
                return False

        if t == c.horizon:
            # Each request that ever arrives under a surviving arrangement
            # must be finished once the horizon is exhausted.
            for ai in belief:
                for request in c.requests:
                    if self._release_of(c, ai, request.request_id) is not None \
                            and not self._request_done(c, request.request_id, statuses):
                        self.memo[key] = False
                        return False
            self.memo[key] = True
            return True

        running = next((i for i, s in enumerate(statuses) if isinstance(s, int)), None)
        if running is not None:
            # Non-preemptive: continuation is forced and identical everywhere.
            stage = c.stage_order[running]
            nxt = self._after_slot(statuses, running, stage.bound)
            result = self._advance_belief(t, nxt, belief, observed)
            self.memo[key] = result
            return result

        # Idle CPU. The policy observes every request released at or before
        # the current slot t: a release at t is already known when deciding
        # what to run in t. Future (t+1...) releases stay invisible. The
        # recorded choice is keyed by the prefix observed before t (which is
        # what the runtime holds when it computes this slot's action).
        visible = observed | {
            rid for ai in belief
            for rid, release in c.arrangements[ai].items()
            if release == t}
        # Prefer doing useful work: try every startable stage before the
        # explicit wait. The wait still wins whenever starting anything would
        # break a deadline reachable only by idling this slot (the A/P case).
        action_options = self._startable(statuses, visible) + [None]
        for pos_stage in action_options:
            if pos_stage is None:
                nxt, action = statuses, None
            else:
                pos, stage = pos_stage
                nxt = self._after_slot(statuses, pos, stage.bound)
                action = (stage.request_id, stage.index)
            # ONE recorded action must keep the WHOLE belief winnable.
            # Arrangements sharing an observed prefix stay grouped inside
            # _advance_belief, so a per-arrangement lucky schedule cannot
            # satisfy this by taking different actions at the same prefix.
            if self._advance_belief(t, nxt, belief, observed):
                self.choices[(t, statuses, observed)] = action
                self.memo[key] = True
                return True
        self.memo[key] = False
        return False


class Policy:
    """Deterministic slot-by-slot action table extracted by the solver."""

    def __init__(self, admitted, choices, reason):
        self.admitted = admitted
        self.choices = choices
        self.reason = reason

    def choose(self, t, statuses, observed):
        """Return None for an explicit wait, else (request_id, stage_index)."""
        key = (t, tuple(statuses), frozenset(observed))
        if key not in self.choices:
            raise KeyError('solver recorded no action for observed prefix')
        return self.choices[key]


def solve(contract):
    game = _Game(contract)
    initial = tuple('p' for _ in contract.stage_order)
    belief = frozenset(range(len(contract.arrangements)))
    admitted = game.win(0, initial, belief, frozenset())
    if admitted:
        reason = 'one online policy meets every hard deadline under all release arrangements'
    else:
        reason = 'no single online policy satisfies every release arrangement from a shared prefix'
    return Policy(admitted, game.choices, reason)


def winnable(contract, t, statuses, belief):
    """Whether the guarantee is still recoverable from an arbitrary state.

    Used for borrow checks: optional work blocks the CPU for several slots,
    during which guaranteed stages cannot run, and the guarantee must still
    be winnable afterwards under every arrangement still plausible. Each
    arrangement is evaluated against exactly the arrivals it would have
    observed by slot t, never the union of arrangements' private knowledge.
    """
    game = _Game(contract)
    groups = {}
    for ai in belief:
        obs = game._arrived_set(contract, ai, t)
        groups.setdefault(obs, []).append(ai)
    return all(game.win(t, tuple(statuses), frozenset(members), obs)
               for obs, members in groups.items())
