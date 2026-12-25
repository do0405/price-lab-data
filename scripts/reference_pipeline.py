"""Continuous bounded raw-reference batches. Cloud contains no database."""
import argparse
import copy
from datetime import datetime,timedelta,timezone
import json
import os
from pathlib import Path
import sys
import uuid

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from price_lab.price_schedule import price_window
MAX_COLLECTION_SECONDS=330*60
# Every package carries the complete collection state (several MB). Closed
# batches share one package until a bound is reached or the run ends.
MAX_BUFFERED_RECORDS=100
PUBLISH_SECONDS=600
MAX_PACKAGE_RECORDS=256
MAX_PACKAGE_BYTES=128*1024**2-8192


def continuation_ready(state,now):
    if price_window(now):return False
    for provider,tasks in state['pending'].items():
        cooldown=state['cooldowns'].get(provider,{})
        retry=cooldown.get('next_retry_at') if cooldown.get('reason')!='WAITING_QUOTA' else None
        if retry and datetime.fromisoformat(retry.replace('Z','+00:00'))>now:continue
        if tasks:return True
    return False


def request_continuation():
    """At most one successor; fixed workflow/main only, cron remains recovery."""
    if (os.environ.get('GITHUB_ACTIONS')!='true' or os.environ.get('GITHUB_REF')!='refs/heads/main'
        or os.environ.get('GITHUB_EVENT_NAME') not in ('schedule','workflow_dispatch')):
        return {'status':'NOT_ACTIONS_MAIN'}
    if price_window(datetime.now(timezone.utc)):return {'status':'WAITING_PRICE_WINDOW'}
    from price_lab.daily_delta_transport import _api
    try:
        current=int(os.environ['GITHUB_RUN_ID'])
        for status in ('queued','in_progress'):
            runs=_api('GET','/actions/workflows/reference-evidence.yml/runs?status='+status+'&per_page=100')['workflow_runs']
            if not isinstance(runs,list) or len(runs)>100:raise ValueError('Invalid continuation listing')
            if any(r.get('id')!=current and r.get('status') in ('queued','in_progress','waiting','requested','pending') for r in runs):
                return {'status':'ALREADY_QUEUED'}
        _api('POST','/actions/workflows/reference-evidence.yml/dispatches',
            payload={'ref':'main','inputs':{'max_requests':'100','max_batches':'100'}})
        return {'status':'DISPATCHED'}
    except Exception:return {'status':'WAITING_SCHEDULE_RECOVERY'}


def assert_database_free_runtime():
    if 'duckdb' in sys.modules or 'price_lab.local_credentials' in sys.modules:
        raise ValueError('Cloud research must not import a database or private credentials')
    for pattern in ('*.duckdb','*.sqlite','*.sqlite3','*.pldata'):
        if next(ROOT.rglob(pattern),None) is not None:raise ValueError('Cloud research must contain raw delta packages only')


def takeover_state(prior,owner,now):
    state=copy.deepcopy(prior['state'])
    # The operator removed daily budgets. Only those obsolete waits are
    # discarded; upstream HTTP and Retry-After controls remain authoritative.
    for provider,value in list(state['cooldowns'].items()):
        if value.get('reason')=='WAITING_QUOTA':state['cooldowns'].pop(provider)
    # A previous machine's plain connection failure is rechecked on this PC
    # after >=60s. Provider HTTP Retry-After and contract failures stay intact.
    observed=datetime.fromisoformat(prior['collected_at'].replace('Z','+00:00'))
    if owner is not None and owner.role=='local' and (now-observed).total_seconds()>=60:
        for provider,value in list(state['cooldowns'].items()):
            if value.get('reason')=='TRANSPORT_UNAVAILABLE':state['cooldowns'].pop(provider)
    return state


def run_pipeline(*,seconds=420,max_requests=100,max_batches=100,work_root=None,owner=None,state_transform=None,service_tick=None):
    from price_lab.research_delta_codec import open_bootstrap,package_digest
    from price_lab.research_delta_transport import newest_package,load_package,publish_package
    from price_lab.research_delta_collect import collect_batch,official_fetcher,extend_sessions
    from price_lab.research_quota import reserve_requests
    from price_lab import daily_delta_transport as daily
    if not 60<=seconds<=MAX_COLLECTION_SECONDS or not 1<=max_requests<=200 or not 1<=max_batches<=100:raise ValueError('Invalid producer bounds')
    clock=lambda:datetime.now(timezone.utc)
    if price_window(clock()):return {'status':'WAITING_PRICE_WINDOW','batches':0,'cloud_database':False}
    work=Path(work_root or ROOT/'data/research');work.mkdir(parents=True,exist_ok=True)
    key=os.environ.get('PRICE_DATA_KEY');end=clock()+timedelta(seconds=seconds)
    bootstrap=open_bootstrap(ROOT/'config/research-bootstrap.pldelta',key)
    if owner is None:
        release=newest_package()
    else:
        from price_lab.research_ownership import read_control
        from price_lab.research_delta_transport import canonical_newest
        control=read_control(key=key)
        release=canonical_newest(control['head']) if control else newest_package()
    prior=load_package(release,work,key=key) if release else None
    if prior and prior['bootstrap_anchor_sha256']!=bootstrap['anchor_sha256']:raise ValueError('Research bootstrap stream mismatch')
    if owner is not None:
        if control and owner.role=='local':owner.prefer_local()
        head=dict(sequence=prior['sequence'],package_sha256=package_digest(prior)) if prior else None
        if not owner.acquire(initial_head=head,anchor_sha256=bootstrap['anchor_sha256']):
            return dict(status='WAITING_OTHER_COLLECTOR',batches=0,published=[],source_requests=0,
                continue_ready=False,cloud_database=False,collector_role=owner.role)
        try:
            if owner.role=='local':owner.prefer_local()
            # Another producer may have committed between the initial read and acquire.
            control=read_control(key=key)
            release=canonical_newest(control['head'])
            prior=load_package(release,work,key=key) if release else None
            return _produce(bootstrap,prior,work,key,end,clock,seconds,max_requests,max_batches,owner,state_transform=state_transform,service_tick=service_tick)
        finally:
            try:owner.release()
            except Exception:pass  # Expiry is the fallback; never roll back a committed head.
    return _produce(bootstrap,prior,work,key,end,clock,seconds,max_requests,max_batches,None,state_transform=state_transform,service_tick=service_tick)


def _produce(bootstrap,prior,work,key,end,clock,seconds,max_requests,max_batches,owner,*,state_transform=None,service_tick=None):
    from price_lab.research_delta_codec import _canonical,package_digest
    from price_lab.research_delta_transport import publish_package
    from price_lab.research_delta_collect import collect_batch,official_fetcher,extend_sessions
    from price_lab.research_quota import reserve_requests
    from price_lab import daily_delta_transport as daily
    state=takeover_state(prior,owner,clock()) if prior else bootstrap['state']
    if prior and prior['bootstrap_anchor_sha256']!=bootstrap['anchor_sha256']:raise ValueError('Research bootstrap stream mismatch')
    if owner is not None:owner.guard(force=True)
    latest_daily=daily.newest_package()
    if latest_daily:
        price=daily.load_package(latest_daily,work,key=key)
        state=extend_sessions(state,price['state']['sessions']['kr'])
        del price
    # The local wrapper can prioritize repairs using its canonical reader.
    # Cloud execution supplies no callback and imports no database code.
    if state_transform is not None:state=state_transform(state)
    fetch=official_fetcher()
    invocation=f"{os.environ.get('GITHUB_RUN_ID','manual')}-{os.environ.get('GITHUB_RUN_ATTEMPT','1')}-{uuid.uuid4().hex}"
    sent=[];status='RUNNING';total_requests=0;yielded=False
    def can_send():
        if owner is not None:owner.guard()
        return not price_window(clock())
    records=[];buffered_since=None;unpublished=False
    def publish_buffer():
        """Commit buffered records with the state that closed their last batch."""
        nonlocal prior,records,buffered_since,unpublished
        if not unpublished:return
        unpublished=False  # An uncertain upload or head commit is never repeated.
        payload=dict(schema='research-delta-v1',stream_id='kr-reference-evidence-v1',
            sequence=prior['sequence']+1 if prior else 1,
            previous_package_sha256=package_digest(prior) if prior else None,
            bootstrap_anchor_sha256=bootstrap['anchor_sha256'],collected_at=clock().isoformat(),records=records,state=state)
        publish_options={}
        if owner is not None:
            owner.guard(force=True)
            publish_options['expected_head']=dict(sequence=prior['sequence'],package_sha256=package_digest(prior)) if prior else None
        published=publish_package(payload,key=key,work_root=work,**publish_options)
        if owner is not None:owner.commit_head(payload)
        sent.append({'sequence':published['sequence'],'records':len(records),'package_sha256':published['package_sha256']})
        prior=payload;records=[];buffered_since=None
        print(json.dumps({'stage':'research_batch','status':status,**sent[-1],'cloud_database':False}),flush=True)
    def fits(added,closing_state):
        if len(records)+len(added)>MAX_PACKAGE_RECORDS:return False
        held={_canonical(record['task']) for record in records}
        if any(_canonical(record['task']) in held for record in added):return False
        return len(_canonical(dict(records=records+added,state=closing_state)))<=MAX_PACKAGE_BYTES
    def collect(index):
        """Close one bounded batch into the buffer; True ends this run."""
        nonlocal state,status,total_requests,yielded,records,buffered_since,unpublished
        if price_window(clock()) or clock()>=end-timedelta(seconds=60):return True
        if owner is not None:
            owner.guard(force=True)
            if owner.role=='local':owner.prefer_local()
        initial={**state['discovery'].get('quota_floor',bootstrap['quota']),'allow_initialize':prior is None}
        last_floor=None
        def reserve(counts,**kwargs):
            nonlocal last_floor
            value=reserve_requests(counts,reservation_id=kwargs.get('reservation_id') or f"{invocation}-{index}",
                initial=initial,now=clock(),key=key)
            if value.get('quota_floor'):
                last_floor=value['quota_floor'];initial.update(last_floor)
            return value
        result=collect_batch(copy.deepcopy(state),fetch=fetch,reserve=reserve,now=clock(),max_requests=max_requests,
            reservation_id=f"{invocation}-{index}",initial=initial,deadline=end-timedelta(seconds=60),clock=clock,
            can_send=can_send)
        closing=result['state'];added=result['records'];status=result['status']
        total_requests+=sum(result['requests_by_provider'].values())
        if last_floor:closing['discovery']['quota_floor']=last_floor
        if not added and prior and closing==(state if unpublished else prior['state']):return True
        # The buffer still closes on its own state if this batch cannot join it.
        if records and added and not fits(added,closing):publish_buffer()
        records=records+added;state=closing;unpublished=True
        if records and buffered_since is None:buffered_since=clock()
        if records and (len(records)>=MAX_BUFFERED_RECORDS or
                clock()>=buffered_since+timedelta(seconds=PUBLISH_SECONDS)):publish_buffer()
        if service_tick is not None:service_tick()
        if owner is not None and owner.role=='cloud' and owner.should_yield():
            yielded=True;status='YIELDED_TO_LOCAL';return True
        return status=='IDLE' or status.startswith('WAITING')
    try:
        for index in range(max_batches):
            if collect(index):break
    except Exception:
        # Closed batches stay valid when a later one fails. A lost lease fails
        # its guard here as well, so nothing is published without ownership.
        try:publish_buffer()
        except Exception:pass
        raise
    publish_buffer()
    return {'status':status,'batches':len(sent),'published':sent,'cloud_database':False,
        'source_requests':total_requests,'continue_ready':not yielded and total_requests>0 and continuation_ready(state,clock()),
        'collector_role':owner.role if owner is not None else 'legacy-test'}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--seconds',type=int,default=420)
    parser.add_argument('--max-requests',type=int,default=100);parser.add_argument('--max-batches',type=int,default=100)
    args=parser.parse_args();assert_database_free_runtime()
    from price_lab.research_ownership import ResearchOwner
    result=run_pipeline(seconds=args.seconds,max_requests=args.max_requests,max_batches=args.max_batches,owner=ResearchOwner('cloud'))
    if args.max_batches>1 and result.get('continue_ready'):
        result['continuation']=request_continuation()
    assert_database_free_runtime();print(json.dumps(result),flush=True)


if __name__=='__main__':main()
