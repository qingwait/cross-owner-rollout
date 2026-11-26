"""Bounded revealed-workload CNP rollout with explicit owner cost responses.

Independent adaptation, not an author-code reproduction. No future events are
passed into rollouts. All realized execution uses the unchanged shared engine.
"""
import copy
import time
from collections import defaultdict
import foundation_environment as env


class QuietState(env.RevealedState):
    def emit(self, kind, sender='environment', recipient='audit', **payload):
        return None


class OwnerAgent:
    """Local objective evaluator; the broker uses serialized returned deltas."""
    def __init__(self, owner, jobs):
        self.owner = owner
        self.jobs = {j: job for j, job in jobs.items() if job['agent'] == owner}

    def reply(self, baseline_completion, proposed_completion):
        def cost(completions):
            return sum(max(0, completions[j]-job['due']) for j, job in self.jobs.items())
        base, proposed = cost(baseline_completion), cost(proposed_completion)
        return dict(owner_id=self.owner, baseline_cost=base, proposed_cost=proposed,
                    tardiness_delta=proposed-base)


def clone_for_rollout(state):
    q = QuietState(state.machine_count)
    # Immutable revealed job descriptions are shared; mutable calendars copied.
    q.now = state.now
    q.jobs = state.jobs
    for name in ('next_op', 'ready_time', 'remaining', 'forced', 'versions', 'down', 'active'):
        setattr(q, name, copy.deepcopy(getattr(state, name)))
    return q


def reserve_forced(state):
    for j in sorted(state.jobs):
        key = env.op_id(j, state.next_op[j])
        if key in state.forced and key not in state.active:
            state.transact(state.offers(j)[0])


def continuation(state, action=None):
    """Full CNP continuation of revealed work, conditional on one optional award."""
    q = clone_for_rollout(state)
    if action is not None:
        j, m = action
        q.transact(q.offer(j, m))
    while True:
        env.schedule(q, 'contract_net', cap=1)
        q.start_at_now()
        points = [tx['end'] if tx['status'] == 'running' else tx['start'] for tx in q.active.values()]
        points += [t for j, t in q.ready_time.items()
                   if t > q.now and q.next_op[j] < len(q.jobs[j]['route'])]
        if not points:
            break
        q.now = min(t for t in points if t > q.now)
        q.complete_at_now()
    if any(q.next_op[j] != len(job['route']) for j, job in q.jobs.items()):
        raise RuntimeError('incomplete rollout')
    costs = defaultdict(int)
    for j, job in q.jobs.items():
        costs[job['agent']] += max(0, q.ready_time[j] - job['due'])
    return dict(costs), q


def rollout_schedule(state, width=4, externality=True):
    reserve_forced(state)
    ready = state.ready()
    if not ready:
        return
    # Round-robin across ATC-ranked jobs prevents width being consumed by a
    # single flexible job; every action is a feasible next-operation award.
    jobs = sorted(ready, key=lambda j: env.priority(state, j, 'dynamic_atc'))
    offers = {j: sorted(state.offers(j), key=env.bid_key) for j in jobs}
    actions = []
    for rank in range(max(map(len, offers.values()))):
        for j in jobs:
            if rank < len(offers[j]):
                actions.append((j, offers[j][rank]['machine_id']))
    actions = actions[:width]
    base, q = continuation(state)
    baseline_completion = dict(q.ready_time)
    state.rollout_evaluations += 1
    state.rollout_decoder_calls += q.decoder_calls
    owners = sorted(base)
    evaluated = []
    for a in actions:
        costs, q = continuation(state, a)
        state.rollout_evaluations += 1
        state.rollout_decoder_calls += q.decoder_calls
        aid = f'{state.now}:J{a[0]}:M{a[1]}'
        state.emit('rollout_proposal', sender='broker', recipient='job_owners',
                   action_id=aid, job_id=a[0], machine_id=a[1],
                   visible_jobs=sorted(state.jobs), baseline_completion=baseline_completion,
                   proposed_completion=dict(q.ready_time))
        deltas = {}
        for owner in owners:
            reply = OwnerAgent(owner, state.jobs).reply(baseline_completion, q.ready_time)
            response = state.emit('owner_cost_response', sender=f'owner_{owner}',
                                  recipient='broker', action_id=aid, **reply)
            deltas[owner] = response['tardiness_delta']
        owner = state.jobs[a[0]]['agent']
        score = sum(deltas.values()) if externality else deltas[owner]
        evaluated.append((score, a, deltas))
    # Strict gain required; ties retain exactly the original CNP schedule.
    best = min(evaluated, key=lambda x: (x[0], actions.index(x[1])))
    chosen = best[1] if best[0] < 0 else None
    state.emit('rollout_decision', sender='broker', recipient='job_owners',
               action=list(chosen) if chosen else None, score=best[0],
               externality_enabled=externality, width=width,
               selected_deltas=best[2], evaluation_count=len(actions)+1)
    if chosen:
        state.rollout_changes += 1
        j, m = chosen
        state.transact(state.offer(j, m))
    env.schedule(state, 'contract_net', cap=1)


def simulate(scenario, method, width=4, timeout=120):
    if method not in ('rollout_global', 'rollout_owner_only'):
        return env.simulate(scenario, method, cap=1, timeout=timeout)
    begin = time.perf_counter()
    state = env.RevealedState(scenario['machine_count'])
    state.rollout_evaluations = state.rollout_decoder_calls = state.rollout_changes = 0
    lookup = {j['job']: j for j in scenario['jobs']}
    for j in scenario['jobs']:
        if j['release'] == 0:
            state.reveal(j)
    events = sorted(copy.deepcopy(scenario['events']),
                    key=lambda x: (x['time'], 0 if x['type']=='failure' else 1, x['id']))
    cursor = 0
    while True:
        if time.perf_counter()-begin > timeout:
            raise TimeoutError(f'{timeout}-second watchdog')
        state.complete_at_now()
        visible = []
        while cursor < len(events) and events[cursor]['time'] == state.now:
            visible.append(events[cursor]); cursor += 1
        if visible:
            state.apply_events(visible, lookup)
        rollout_schedule(state, width, externality=method=='rollout_global')
        state.start_at_now()
        points = [events[cursor]['time']] if cursor < len(events) else []
        points += [tx['end'] if tx['status']=='running' else tx['start'] for tx in state.active.values()]
        points += [t for j,t in state.ready_time.items()
                   if t > state.now and state.next_op[j] < len(state.jobs[j]['route'])]
        if not points:
            break
        state.now = min(t for t in points if t > state.now)
    if any(state.next_op[j] != len(job['route']) for j,job in state.jobs.items()):
        raise RuntimeError('incomplete schedule')
    return {'scenario_id': scenario['scenario_id'], 'method': method, 'width': width,
            'runtime': time.perf_counter()-begin, 'segments': state.segments, 'log': state.log,
            'message_count': state.message_count, 'payload_bytes': state.message_bytes,
            'decoder_calls': state.decoder_calls, 'rollout_evaluations': state.rollout_evaluations,
            'rollout_decoder_calls': state.rollout_decoder_calls,
            'rollout_changes': state.rollout_changes}
