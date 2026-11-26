"""Shared online simulator and serialized logical-agent Contract-Net adapters.

Policies receive a revealed-state view; the external driver alone reads future events.
All committed intervals use the same versioned transactional calendar.
"""
from __future__ import annotations
import copy,json,math,time

IDENTITY=('operation_id','machine_id','start','end','bid_id','lease_id','reservation_version')

def op_id(j,k):return f'J{j}_O{k}'

def earliest_gap(now,duration,intervals):
    start=now
    for a,b in sorted(intervals):
        if b<=start:continue
        if start+duration<=a:break
        start=max(start,b)
    return start,start+duration

class RevealedState:
    def __init__(self,machine_count):
        self.machine_count=machine_count
        self.now=0
        self.jobs={}
        self.next_op={}
        self.ready_time={}
        self.remaining={}
        self.forced={}
        self.active={}
        self.versions=[0]*machine_count
        self.down={m:[] for m in range(machine_count)}
        self.log=[]
        self.segments=[]
        self.bid_counter=0
        self.lease_counter=0
        self.commits={}
        self.prepared={}
        self.decoder_calls=0
        self.message_count=0
        self.message_bytes=0

    def emit(self,kind,sender='environment',recipient='audit',**payload):
        # Real serialization between logical agents, no claimed process isolation.
        record={'index':len(self.log),'time':self.now,'type':kind,'sender':sender,'recipient':recipient,**payload}
        raw=json.dumps(record,sort_keys=True,separators=(',',':')).encode()
        decoded=json.loads(raw)
        self.log.append(decoded)
        self.message_count+=1
        self.message_bytes+=len(raw)
        return decoded

    def reveal(self,job):
        j=copy.deepcopy(job)
        self.jobs[j['job']]=j
        self.next_op[j['job']]=0
        self.ready_time[j['job']]=j['release']
        self.emit('job_revealed',job_id=j['job'],release=j['release'])

    def intervals(self,m):
        return [(x['start'],x['end']) for x in self.active.values() if x['machine_id']==m]+self.down[m]

    def ready(self):
        return [j for j,x in self.jobs.items() if self.next_op[j]<len(x['route'])
                and op_id(j,self.next_op[j]) not in self.active and self.ready_time[j]<=self.now]

    def offer(self,j,m,extra=None,record=True):
        self.decoder_calls+=1
        job=self.jobs[j];k=self.next_op[j];key=op_id(j,k)
        p=self.remaining.get(key,job['durations'][k])
        release=max(self.now,self.ready_time[j])
        s,e=earliest_gap(release,p,self.intervals(m)+(extra or []))
        downstream=sum(job['durations'][k+1:])
        bid={'operation_id':key,'job_id':j,'operation_index':k,'machine_id':m,
            'start':s,'end':e,'bid_id':f'B{self.bid_counter:07d}',
            'lease_id':f'L{self.lease_counter:07d}', 'reservation_version':self.versions[m],
            'projected_tardiness':max(0,e+downstream-job['due']),
            'ready_time':self.ready_time[j],'remaining_after':downstream,'due':job['due']}
        if record:
            self.bid_counter+=1;self.lease_counter+=1
            self.emit('bid',sender=f'machine_{m}',recipient=f'owner_{job["agent"]}',**bid)
        return bid

    def offers(self,j,reassign=True,record=True):
        job=self.jobs[j];k=self.next_op[j];key=op_id(j,k)
        machines=[self.forced[key]] if key in self.forced else job['eligibility'][k] if reassign else [job['route'][k]]
        if record:self.emit('call_for_proposals',sender=f'owner_{job["agent"]}',recipient='eligible_machines',
                            operation_id=key,machines=machines,due=job['due'],remaining_after=sum(job['durations'][k+1:]))
        return [self.offer(j,m,record=record) for m in machines]

    def prepare(self,bid):
        m=bid['machine_id'];key=bid['operation_id']
        valid=(bid['reservation_version']==self.versions[m] and key not in self.active
               and bid['start']>=self.now and bid['end']>bid['start']
               and all(bid['end']<=a or bid['start']>=b for a,b in self.intervals(m)))
        if not valid:
            self.emit('stale_or_conflicting_offer_rejected',**{k:bid[k] for k in IDENTITY})
            return False
        self.prepared[bid['lease_id']]=dict(bid)
        self.emit('prepare',sender='broker',recipient=f'machine_{m}',**bid)
        self.emit('prepared',sender=f'machine_{m}',recipient='broker',**bid)
        return True

    def commit(self,bid):
        lease=bid['lease_id'];m=bid['machine_id'];key=bid['operation_id']
        if lease in self.commits:
            same=all(self.commits[lease][k]==bid[k] for k in IDENTITY)
            self.emit('duplicate_commit_idempotent' if same else 'duplicate_commit_mismatch_rejected',**{k:bid[k] for k in IDENTITY})
            return same
        if self.prepared.get(lease)!=bid or bid['reservation_version']!=self.versions[m]:
            self.emit('commit_rejected',**{k:bid[k] for k in IDENTITY});return False
        self.emit('commit',sender='broker',recipient=f'machine_{m}',**bid)
        self.active[key]=dict(bid,status='reserved')
        self.commits[lease]=dict(bid)
        self.versions[m]+=1
        self.prepared.pop(lease,None)
        return True

    def transact(self,bid):
        self.emit('award',sender=f'owner_{self.jobs[bid["job_id"]]["agent"]}',recipient='broker',**bid)
        if not self.prepare(bid) or not self.commit(bid):raise RuntimeError('fresh transaction rejected')

    def cancel(self,key,event_id,reason):
        tx=self.active.pop(key)
        self.versions[tx['machine_id']]+=1
        self.emit('cancellation',event_id=event_id,reason=reason,**{k:tx[k] for k in IDENTITY})
        return tx

    def segment(self,tx,end):
        if end<=tx['start']:return
        record={k:tx[k] for k in IDENTITY}
        record.update(segment_start=tx['start'],segment_end=end,job_id=tx['job_id'],operation_index=tx['operation_index'])
        self.segments.append(record)
        self.emit('execution_segment',**record)

    def complete_at_now(self):
        for key,tx in sorted(list(self.active.items())):
            if tx['status']=='running' and tx['end']==self.now:
                self.segment(tx,self.now)
                self.emit('finish',**{k:tx[k] for k in IDENTITY})
                self.active.pop(key)
                self.versions[tx['machine_id']]+=1
                self.remaining.pop(key,None);self.forced.pop(key,None)
                j=tx['job_id'];self.next_op[j]+=1;self.ready_time[j]=self.now

    def apply_events(self,events,job_lookup):
        for ev in events:
            self.emit('event_revealed',event=ev)
            for key,tx in sorted(list(self.active.items())):
                if tx['status']=='reserved':self.cancel(key,ev['id'],'exogenous_reschedule')
            if ev['type']=='failure':
                m=ev['machine'];self.down[m].append((self.now,ev['repair_end']));self.versions[m]+=1
                for key,tx in sorted(list(self.active.items())):
                    if tx['machine_id']==m and tx['status']=='running':
                        self.segment(tx,self.now)
                        remaining=tx['end']-self.now
                        self.cancel(key,ev['id'],'failure_interrupt_preempt_resume')
                        self.remaining[key]=remaining;self.forced[key]=m
                        self.ready_time[tx['job_id']]=ev['repair_end']
            elif ev['type']=='arrival':self.reveal(job_lookup[ev['job']])
            else:raise ValueError('unknown event')

    def start_at_now(self):
        for tx in sorted(self.active.values(),key=lambda x:x['operation_id']):
            if tx['status']=='reserved' and tx['start']==self.now:
                tx['status']='running'
                self.emit('start',**{k:tx[k] for k in IDENTITY})

def bid_key(b):return b['projected_tardiness'],b['end'],b['machine_id']

def priority(state,j,rule):
    job=state.jobs[j];k=state.next_op[j]
    if rule=='dynamic_fcfs':return state.ready_time[j],job['release'],j
    if rule=='dynamic_edd':return job['due'],j
    ready=state.ready()
    mean=sum(state.remaining.get(op_id(x,state.next_op[x]),state.jobs[x]['durations'][state.next_op[x]]) for x in ready)/max(1,len(ready))
    p=state.remaining.get(op_id(j,k),job['durations'][k])
    rem=0 if rule=='atc_standard' else sum(job['durations'][k+1:])
    score=math.exp(-max(job['due']-state.now-p-rem,0)/(2*mean))/p
    return -score,j

def schedule(state,method,cap=1,variant='competitive'):
    # Reserve suspended work at the announced repair end before allocating others.
    # It is intentionally not restricted to ready(): repair may still be future.
    for j in sorted(state.jobs):
        if op_id(j,state.next_op[j]) in state.forced and op_id(j,state.next_op[j]) not in state.active:
            state.transact(state.offers(j)[0])
    if method=='contract_net':
        for round_no in range(cap):
            pending=state.ready()
            if not pending:break
            state.emit('negotiation_round',round_number=round_no+1)
            awards={}
            for j in sorted(pending):
                bids=state.offers(j,reassign=variant!='no_reassignment')
                chosen=min(bids,key=(lambda b:b['machine_id']) if variant=='first_feasible' else bid_key)
                awards.setdefault(chosen['machine_id'],[]).append((j,chosen))
            for m,options in sorted(awards.items()):
                winner=min(options,key=lambda x:priority(state,x[0],'dynamic_atc'))
                state.transact(winner[1])
                for j,b in options:
                    if j!=winner[0]:state.emit('award_conflict_withdrawn',**{k:b[k] for k in IDENTITY})
        while state.ready():
            j=min(state.ready(),key=lambda j:priority(state,j,'dynamic_atc'))
            state.emit('round_cap_fallback',job_id=j)
            bids=state.offers(j,reassign=variant!='no_reassignment')
            state.transact(min(bids,key=(lambda b:b['machine_id']) if variant=='first_feasible' else bid_key))
    elif method=='centralized_greedy':
        while state.ready():
            ready=state.ready()
            pool=[b for j in ready for b in state.offers(j)]
            scored=[]
            for bid in pool:
                estimate=bid['projected_tardiness']
                for j in ready:
                    if j==bid['job_id']:continue
                    alternatives=state.offers(j,record=False)
                    adjusted=[]
                    for alt in alternatives:
                        m=alt['machine_id']
                        if m==bid['machine_id']:
                            alt=state.offer(j,m,extra=[(bid['start'],bid['end'])],record=False)
                        adjusted.append(alt['projected_tardiness'])
                    estimate+=min(adjusted)
                scored.append(((estimate,bid['end'],bid['job_id'],bid['machine_id']),bid))
            state.transact(min(scored,key=lambda x:x[0])[1])
    else:
        while state.ready():
            j=min(state.ready(),key=lambda j:priority(state,j,method))
            state.transact(min(state.offers(j),key=bid_key))

def simulate(scenario,method,cap=1,variant='competitive',timeout=60.0):
    begin=time.perf_counter()
    state=RevealedState(scenario['machine_count'])
    lookup={j['job']:j for j in scenario['jobs']}
    for j in scenario['jobs']:
        if j['release']==0:state.reveal(j)
    # Future events remain outside the state passed to policies.
    events=sorted(copy.deepcopy(scenario['events']),key=lambda x:(x['time'],0 if x['type']=='failure' else 1,x['id']))
    cursor=0;iterations=0
    while True:
        if time.perf_counter()-begin>timeout:raise TimeoutError('60-second per-run watchdog')
        iterations+=1
        if iterations>100000:raise RuntimeError('simulation did not terminate')
        state.complete_at_now()
        visible=[]
        while cursor<len(events) and events[cursor]['time']==state.now:
            visible.append(events[cursor]);cursor+=1
        if visible:state.apply_events(visible,lookup)
        schedule(state,method,cap,variant)
        state.start_at_now()
        points=[]
        if cursor<len(events):points.append(events[cursor]['time'])
        points.extend(tx['end'] if tx['status']=='running' else tx['start'] for tx in state.active.values())
        points.extend(t for j,t in state.ready_time.items() if t>state.now and state.next_op[j]<len(state.jobs[j]['route']))
        if not points:break
        next_time=min(t for t in points if t>state.now)
        state.now=next_time
    if any(state.next_op[j]!=len(job['route']) for j,job in state.jobs.items()):raise RuntimeError('incomplete schedule')
    runtime=time.perf_counter()-begin
    return {'scenario_id':scenario['scenario_id'],'method':method,'cap':cap,'variant':variant,
            'runtime':runtime,'segments':state.segments,'log':state.log,
            'message_count':state.message_count,'payload_bytes':state.message_bytes,
            'decoder_calls':state.decoder_calls}
