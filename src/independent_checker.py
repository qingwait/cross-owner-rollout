"""Independent validation and metrics; no imports from the scheduling environment."""
from collections import defaultdict

FIELDS=('operation_id','machine_id','start','end','bid_id','lease_id','reservation_version')

def validate(scenario,result):
    errors=[]
    def require(condition,message):
        if not condition:errors.append(message)
    jobs={j['job']:j for j in scenario['jobs']}
    expected={f'J{j}_O{k}':(j,k,p) for j,job in jobs.items() for k,p in enumerate(job['durations'])}
    events={e['id']:e for e in scenario['events']}
    failures=[e for e in events.values() if e['type']=='failure']
    logs=result['log'];bids={};steps=defaultdict(set);commits={};active={};versions=defaultdict(int)
    revealed=set();seen_events=set();starts={};finishes={};cancelled={};segment_logs=[];last_time=-1
    for index,r in enumerate(logs):
        t=r['time'];kind=r['type'];lease=r.get('lease_id');key=r.get('operation_id')
        require(index==r['index'] and t>=last_time,f'log_order:{index}')
        last_time=t
        if kind=='job_revealed':
            require(r['job_id'] in jobs,f'unknown_job:{index}')
            require(t==jobs[r['job_id']]['release'],f'early_or_late_reveal:{index}')
            revealed.add(r['job_id'])
        if kind=='event_revealed':
            ev=r['event'];require(ev['id'] in events and ev==events[ev['id']] and t==ev['time'],f'event_fidelity:{index}')
            seen_events.add(ev['id'])
            if ev['type']=='failure':
                # Environment increments after cancellations, so defer version accounting.
                pass
        if kind=='bid':
            require(key in expected,f'unknown_operation:{index}')
            if key in expected:
                j,k,p=expected[key]
                require(j in revealed,f'unrevealed_job_bid:{index}')
                require(r['machine_id'] in jobs[j]['eligibility'][k],f'ineligible_bid:{index}')
                require(r['start']>=max(t,jobs[j]['release']),f'past_bid:{index}')
            require(lease not in bids,f'duplicate_bid_lease:{index}')
            bids[lease]=r;steps[lease].add(kind)
        if kind in ('award','prepare','prepared','commit','start','finish','cancellation','execution_segment'):
            require(lease in bids,f'no_bid:{index}')
            if lease in bids:
                require(all(r.get(f)==bids[lease].get(f) for f in FIELDS),f'interval_identity_mismatch:{index}')
            steps[lease].add(kind)
        if kind=='commit':
            require({'award','prepare','prepared'}<=steps[lease],f'incomplete_transaction:{index}')
            require(lease not in commits and key not in active,f'duplicate_active_commit:{index}')
            # Version verification is independently reconstructed below, including event increments.
            require(r['start']>=t and r['end']>r['start'],f'invalid_commit_interval:{index}')
            for other in active.values():
                if other['machine_id']==r['machine_id']:
                    require(r['end']<=other['start'] or r['start']>=other['end'],f'reservation_overlap:{index}')
            for ev in failures:
                if ev['id'] in seen_events and ev['machine']==r['machine_id']:
                    require(r['end']<=ev['time'] or r['start']>=ev['repair_end'],f'known_outage_commit:{index}')
            commits[lease]=r;active[key]=r
        if kind=='start':
            require(key in active and active[key]['lease_id']==lease,f'start_without_active_commit:{index}')
            require(t==r['start'] and lease not in starts,f'silent_start_shift:{index}')
            starts[lease]=t
        if kind=='finish':
            require(lease in starts and t==r['end'],f'silent_finish_shift:{index}')
            require(key in active and active[key]['lease_id']==lease,f'finish_without_active:{index}')
            finishes[lease]=t;active.pop(key,None)
        if kind=='cancellation':
            require(key in active and active[key]['lease_id']==lease,f'cancel_without_active:{index}')
            ev=events.get(r['event_id'])
            require(ev is not None and ev['id'] in seen_events and ev['time']==t,f'unauthorized_cancel:{index}')
            if r['reason']=='failure_interrupt_preempt_resume':
                require(ev is not None and ev['type']=='failure' and ev['machine']==r['machine_id'] and lease in starts and r['start']<t<r['end'],f'invalid_interrupt:{index}')
            else:
                require(r['reason']=='exogenous_reschedule' and lease not in starts,f'cancel_running_without_failure:{index}')
            cancelled[lease]=r;active.pop(key,None)
        if kind=='execution_segment':segment_logs.append({f:r[f] for f in result['segments'][0]} if result['segments'] else r)
    require(not active,'unresolved_active_reservations')
    require(set(events)==seen_events,'missing_events')
    require(set(jobs)==revealed,'missing_jobs')
    require(segment_logs==result['segments'],'segments_vs_log_mismatch')
    # Reconstruct reservation versions independently, honoring the documented event order.
    versions=defaultdict(int);pending_failure=None
    for r in logs:
        kind=r['type']
        if pending_failure is not None and kind!='cancellation':
            versions[pending_failure]+=1;pending_failure=None
        if kind=='event_revealed' and r['event']['type']=='failure':pending_failure=r['event']['machine']
        if kind in ('bid','prepare','prepared','commit'):
            require(r['reservation_version']==versions[r['machine_id']],f'version_mismatch:{r["index"]}')
        if kind in ('commit','cancellation','finish'):versions[r['machine_id']]+=1
    segments=defaultdict(list);by_machine=defaultdict(list)
    for s in result['segments']:
        key=s['operation_id'];require(key in expected,f'unknown_segment:{key}')
        require(s['segment_end']>s['segment_start'],f'empty_segment:{key}')
        require(s['lease_id'] in starts,f'unstarted_segment:{key}')
        require(s['segment_start']==s['start'],f'segment_start_shift:{key}')
        end=cancelled.get(s['lease_id'],{}).get('time',s['end'])
        require(s['segment_end']==end,f'segment_end_shift:{key}')
        segments[key].append(s);by_machine[s['machine_id']].append(s)
        if key in expected:
            j,k,p=expected[key]
            require(s['machine_id'] in jobs[j]['eligibility'][k],f'ineligible_execution:{key}')
        for ev in failures:
            if ev['machine']==s['machine_id']:
                require(s['segment_end']<=ev['time'] or s['segment_start']>=ev['repair_end'],f'execution_during_outage:{key}')
    completion={}
    for key,(j,k,p) in expected.items():
        ss=sorted(segments[key],key=lambda s:s['segment_start'])
        require(sum(s['segment_end']-s['segment_start'] for s in ss)==p,f'operation_conservation:{key}')
        if not ss:continue
        require(ss[0]['segment_start']>=jobs[j]['release'],f'release_violation:{key}')
        for a,b in zip(ss,ss[1:]):
            canc=cancelled.get(a['lease_id'],{});ev=events.get(canc.get('event_id'),{})
            require(canc.get('reason')=='failure_interrupt_preempt_resume' and a['machine_id']==b['machine_id'],f'voluntary_preemption_or_migration:{key}')
            require(b['segment_start']==ev.get('repair_end'),f'resume_not_at_repair:{key}')
        completion[key]=ss[-1]['segment_end']
        if k:
            prev=f'J{j}_O{k-1}'
            require(prev in completion and ss[0]['segment_start']>=completion.get(prev,float('inf')),f'precedence:{key}')
    for m,ss in by_machine.items():
        ss=sorted(ss,key=lambda s:s['segment_start'])
        for a,b in zip(ss,ss[1:]):require(a['segment_end']<=b['segment_start'],f'machine_capacity:{m}')
    for lease,r in commits.items():
        require(lease in cancelled or lease in finishes,f'unresolved_commit:{lease}')
    job_completion={j:completion.get(f'J{j}_O{len(job["route"])-1}') for j,job in jobs.items()}
    total=sum(max(0,c-jobs[j]['due']) for j,c in job_completion.items() if c is not None)
    makespan=max((c for c in job_completion.values() if c is not None),default=0)
    return {'feasibility_status':'FEASIBLE' if not errors else 'INFEASIBLE','errors':errors,
            'total_tardiness':total if not errors else None,'makespan':makespan if not errors else None,
            'job_completion':job_completion,'checked_operations':len(expected),'checked_segments':len(result['segments'])}
