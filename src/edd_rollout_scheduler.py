"""EDD-continuation rollout control; proposal generation matches frozen CNP rollout."""
import copy
import time
from collections import defaultdict

import foundation_environment as env
import rollout_scheduler as frozen


def continuation_edd(state, action=None):
    """Complete currently revealed jobs using EDD only; never consult future events."""
    q = frozen.clone_for_rollout(state)
    if action is not None:
        j, m = action
        q.transact(q.offer(j, m))
    while True:
        env.schedule(q, 'dynamic_edd')
        q.start_at_now()
        points = [tx['end'] if tx['status'] == 'running' else tx['start']
                  for tx in q.active.values()]
        points += [t for j, t in q.ready_time.items()
                   if t > q.now and q.next_op[j] < len(q.jobs[j]['route'])]
        if not points:
            break
        q.now = min(t for t in points if t > q.now)
        q.complete_at_now()
    if any(q.next_op[j] != len(job['route']) for j, job in q.jobs.items()):
        raise RuntimeError('incomplete EDD rollout')
    costs = defaultdict(int)
    for j, job in q.jobs.items():
        costs[job['agent']] += max(0, q.ready_time[j] - job['due'])
    return dict(costs), q


def proposal_actions(state, width=8):
    ready = state.ready()
    if not ready:
        return []
    jobs = sorted(ready, key=lambda j: env.priority(state, j, 'dynamic_atc'))
    offers = {j: sorted(state.offers(j), key=env.bid_key) for j in jobs}
    actions = []
    for rank in range(max(map(len, offers.values()))):
        for j in jobs:
            if rank < len(offers[j]):
                actions.append((j, offers[j][rank]['machine_id']))
    return actions[:width]


def evaluate_actions(state, width=8):
    """Return identical evaluated alternatives and owner deltas for both scorers."""
    actions = proposal_actions(state, width)
    baseline, q = continuation_edd(state)
    baseline_completion = dict(q.ready_time)
    state.rollout_evaluations += 1
    state.rollout_decoder_calls += q.decoder_calls
    owners = sorted(baseline)
    evaluated = []
    for order, action in enumerate(actions):
        costs, q = continuation_edd(state, action)
        state.rollout_evaluations += 1
        state.rollout_decoder_calls += q.decoder_calls
        action_id = f'{state.now}:J{action[0]}:M{action[1]}'
        state.emit('rollout_proposal', sender='broker', recipient='job_owners',
                   action_id=action_id, proposal_order=order, job_id=action[0],
                   machine_id=action[1], visible_jobs=sorted(state.jobs),
                   baseline_completion=baseline_completion,
                   proposed_completion=dict(q.ready_time))
        deltas = {}
        for owner in owners:
            reply = frozen.OwnerAgent(owner, state.jobs).reply(baseline_completion,
                                                               q.ready_time)
            response = state.emit('owner_cost_response', sender=f'owner_{owner}',
                                  recipient='broker', action_id=action_id, **reply)
            deltas[owner] = response['tardiness_delta']
        evaluated.append({'action': action, 'action_id': action_id,
                          'proposal_order': order, 'deltas': deltas})
    return baseline, actions, evaluated


def rollout_schedule_edd(state, width=8, externality=True):
    frozen.reserve_forced(state)
    if not state.ready():
        return
    _, actions, evaluated = evaluate_actions(state, width)
    if not evaluated:
        env.schedule(state, 'dynamic_edd')
        return
    owner = lambda item: state.jobs[item['action'][0]]['agent']
    for item in evaluated:
        item['score'] = sum(item['deltas'].values()) if externality else item['deltas'][owner(item)]
    best = min(evaluated, key=lambda item: (item['score'], item['proposal_order']))
    chosen = best['action'] if best['score'] < 0 else None
    state.emit('rollout_decision', sender='broker', recipient='job_owners',
               action=list(chosen) if chosen else None, score=best['score'],
               externality_enabled=externality, width=width,
               selected_deltas=best['deltas'], evaluation_count=len(actions) + 1,
               continuation_policy='dynamic_edd',
               evaluated=[{'action': list(x['action']), 'score': x['score'],
                           'deltas': x['deltas']} for x in evaluated])
    if chosen:
        state.rollout_changes += 1
        state.transact(state.offer(*chosen))
    env.schedule(state, 'dynamic_edd')


def simulate(scenario, method, width=8, timeout=120):
    if method not in ('edd_rollout_global', 'edd_rollout_owner_only'):
        raise ValueError(f'unsupported EDD rollout method: {method}')
    begin = time.perf_counter()
    state = env.RevealedState(scenario['machine_count'])
    state.rollout_evaluations = state.rollout_decoder_calls = state.rollout_changes = 0
    lookup = {j['job']: j for j in scenario['jobs']}
    for job in scenario['jobs']:
        if job['release'] == 0:
            state.reveal(job)
    events = sorted(copy.deepcopy(scenario['events']),
                    key=lambda x: (x['time'], 0 if x['type'] == 'failure' else 1, x['id']))
    cursor = 0
    while True:
        if time.perf_counter() - begin > timeout:
            raise TimeoutError(f'{timeout}-second watchdog')
        state.complete_at_now()
        visible = []
        while cursor < len(events) and events[cursor]['time'] == state.now:
            visible.append(events[cursor]); cursor += 1
        if visible:
            state.apply_events(visible, lookup)
        rollout_schedule_edd(state, width,
                             externality=method == 'edd_rollout_global')
        state.start_at_now()
        points = [events[cursor]['time']] if cursor < len(events) else []
        points += [tx['end'] if tx['status'] == 'running' else tx['start']
                   for tx in state.active.values()]
        points += [t for j, t in state.ready_time.items()
                   if t > state.now and state.next_op[j] < len(state.jobs[j]['route'])]
        if not points:
            break
        state.now = min(t for t in points if t > state.now)
    if any(state.next_op[j] != len(job['route']) for j, job in state.jobs.items()):
        raise RuntimeError('incomplete EDD rollout schedule')
    return {'scenario_id': scenario['scenario_id'], 'method': method, 'width': width,
            'runtime': time.perf_counter() - begin, 'segments': state.segments,
            'log': state.log, 'message_count': state.message_count,
            'payload_bytes': state.message_bytes, 'decoder_calls': state.decoder_calls,
            'rollout_evaluations': state.rollout_evaluations,
            'rollout_decoder_calls': state.rollout_decoder_calls,
            'rollout_changes': state.rollout_changes}
