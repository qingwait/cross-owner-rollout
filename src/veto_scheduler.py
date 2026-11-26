"""Owner-veto arm layered on the byte-frozen rollout implementations."""
import copy
import time

import foundation_environment as env
import rollout_scheduler as cnp
import edd_rollout_scheduler as edd


def _actions(state, width):
    ready = state.ready()
    if not ready:
        return []
    jobs = sorted(ready, key=lambda j: env.priority(state, j, "dynamic_atc"))
    offers = {j: sorted(state.offers(j), key=env.bid_key) for j in jobs}
    actions = []
    for rank in range(max(map(len, offers.values()))):
        for job in jobs:
            if rank < len(offers[job]):
                actions.append((job, offers[job][rank]["machine_id"]))
    return actions[:width]


def _evaluate_cnp(state, width):
    actions = _actions(state, width)
    _, baseline_state = cnp.continuation(state)
    baseline_completion = dict(baseline_state.ready_time)
    state.rollout_evaluations += 1
    state.rollout_decoder_calls += baseline_state.decoder_calls
    owners = sorted({job["agent"] for job in state.jobs.values()})
    evaluated = []
    for order, action in enumerate(actions):
        _, candidate_state = cnp.continuation(state, action)
        state.rollout_evaluations += 1
        state.rollout_decoder_calls += candidate_state.decoder_calls
        action_id = f"{state.now}:J{action[0]}:M{action[1]}"
        state.emit(
            "rollout_proposal", sender="broker", recipient="job_owners",
            action_id=action_id, proposal_order=order, job_id=action[0],
            machine_id=action[1], visible_jobs=sorted(state.jobs),
            baseline_completion=baseline_completion,
            proposed_completion=dict(candidate_state.ready_time),
        )
        deltas = {}
        for owner in owners:
            reply = cnp.OwnerAgent(owner, state.jobs).reply(
                baseline_completion, candidate_state.ready_time
            )
            response = state.emit(
                "owner_cost_response", sender=f"owner_{owner}",
                recipient="broker", action_id=action_id, **reply
            )
            deltas[owner] = response["tardiness_delta"]
        evaluated.append({
            "action": action, "action_id": action_id,
            "proposal_order": order, "deltas": deltas,
        })
    return actions, evaluated


def select_veto(evaluated):
    """Pure selection helper used by both policies and unit tests."""
    scored = []
    for item in evaluated:
        row = dict(item)
        row["score"] = sum(row["deltas"].values())
        scored.append(row)
    global_best = min(
        scored, key=lambda x: (x["score"], x["proposal_order"])
    ) if scored else None
    retained = [x for x in scored if all(v <= 0 for v in x["deltas"].values())]
    best = min(
        retained, key=lambda x: (x["score"], x["proposal_order"])
    ) if retained else None
    chosen = best if best is not None and best["score"] < 0 else None
    return global_best, retained, chosen, scored


def _decision(state, actions, evaluated, continuation):
    global_best, retained, chosen, scored = select_veto(evaluated)
    vetoed_global = bool(
        global_best and any(v > 0 for v in global_best["deltas"].values())
    )
    if vetoed_global:
        state.veto_rejections += 1
    state.veto_opportunities += int(global_best is not None)
    state.veto_empty += int(not retained)
    state.veto_second_choice += int(
        chosen is not None and global_best is not None
        and chosen["action"] != global_best["action"]
    )
    action = chosen["action"] if chosen else None
    state.emit(
        "rollout_decision", sender="broker", recipient="job_owners",
        action=list(action) if action else None,
        score=chosen["score"] if chosen else (
            min((x["score"] for x in retained), default=None)
        ),
        externality_enabled=True, owner_veto_enabled=True,
        width=8, selected_deltas=chosen["deltas"] if chosen else None,
        evaluation_count=len(actions) + 1,
        continuation_policy=continuation,
        vetoed_global_best=vetoed_global,
        global_best_action=list(global_best["action"]) if global_best else None,
        global_best_score=global_best["score"] if global_best else None,
        retained_count=len(retained),
        evaluated=[{
            "action": list(x["action"]), "proposal_order": x["proposal_order"],
            "score": x["score"], "deltas": x["deltas"],
        } for x in scored],
    )
    if action:
        state.rollout_changes += 1
        state.transact(state.offer(*action))
    return action


def rollout_schedule(state, continuation, width=8):
    cnp.reserve_forced(state)
    if not state.ready():
        return
    if continuation == "contract_net":
        actions, evaluated = _evaluate_cnp(state, width)
    elif continuation == "dynamic_edd":
        _, actions, evaluated = edd.evaluate_actions(state, width)
    else:
        raise ValueError(continuation)
    if evaluated:
        _decision(state, actions, evaluated, continuation)
    env.schedule(state, continuation, cap=1)


def simulate(scenario, continuation, width=8, timeout=120):
    begin = time.perf_counter()
    state = env.RevealedState(scenario["machine_count"])
    for name in (
        "rollout_evaluations", "rollout_decoder_calls", "rollout_changes",
        "veto_opportunities", "veto_rejections", "veto_empty",
        "veto_second_choice",
    ):
        setattr(state, name, 0)
    lookup = {j["job"]: j for j in scenario["jobs"]}
    for job in scenario["jobs"]:
        if job["release"] == 0:
            state.reveal(job)
    events = sorted(
        copy.deepcopy(scenario["events"]),
        key=lambda x: (x["time"], 0 if x["type"] == "failure" else 1, x["id"]),
    )
    cursor = 0
    while True:
        if time.perf_counter() - begin > timeout:
            raise TimeoutError(f"{timeout}-second watchdog")
        state.complete_at_now()
        visible = []
        while cursor < len(events) and events[cursor]["time"] == state.now:
            visible.append(events[cursor])
            cursor += 1
        if visible:
            state.apply_events(visible, lookup)
        rollout_schedule(state, continuation, width)
        state.start_at_now()
        points = [events[cursor]["time"]] if cursor < len(events) else []
        points += [
            tx["end"] if tx["status"] == "running" else tx["start"]
            for tx in state.active.values()
        ]
        points += [
            ready for job, ready in state.ready_time.items()
            if ready > state.now
            and state.next_op[job] < len(state.jobs[job]["route"])
        ]
        if not points:
            break
        state.now = min(t for t in points if t > state.now)
    if any(
        state.next_op[j] != len(job["route"])
        for j, job in state.jobs.items()
    ):
        raise RuntimeError("incomplete owner-veto schedule")
    return {
        "scenario_id": scenario["scenario_id"],
        "method": f"{continuation}_owner_veto",
        "width": width,
        "runtime": time.perf_counter() - begin,
        "segments": state.segments,
        "log": state.log,
        "message_count": state.message_count,
        "payload_bytes": state.message_bytes,
        "decoder_calls": state.decoder_calls,
        "rollout_evaluations": state.rollout_evaluations,
        "rollout_decoder_calls": state.rollout_decoder_calls,
        "rollout_changes": state.rollout_changes,
        "veto_opportunities": state.veto_opportunities,
        "veto_rejections": state.veto_rejections,
        "veto_empty": state.veto_empty,
        "veto_second_choice": state.veto_second_choice,
    }
