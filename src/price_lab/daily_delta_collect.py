"""DB-free, injected-provider daily collection; publishing owns cursor advancement.

``prior_payload`` must have come from open_package and ``bootstrap`` from
verify_bootstrap. Validation here checks structure, not an external signature.
No DB, filesystem cache, credentials or default provider is created. Failures of
required price/action/benchmark collection produce no next payload, except
explicitly deferred empty KRX boards. Reference responses are independent raw
evidence and never invent publication availability.
"""
import copy
from datetime import date,datetime,timezone
import json
import math

import pandas as pd

from .daily_delta_codec import (ASSET_COLUMNS,MARKETS,RAW_COLUMNS,MAX_RAW_BYTES,
                               _bootstrap_body,_canonical,_json_tree,package_digest,validate_payload)
from .providers import BENCHMARKS,MarketBatch,completed_sessions
from .price_contract import BAR_METADATA,ASSET_METADATA,metadata_columns,normalize_frame_metadata


def _native(value):
    if isinstance(value,dict):return {k:_native(v) for k,v in value.items()}
    if isinstance(value,(list,tuple)):return [_native(v) for v in value]
    if value is None or value is pd.NA or value is pd.NaT:return None
    if isinstance(value,(datetime,date,pd.Timestamp)):return value.isoformat()
    if hasattr(value,'item'):return _native(value.item())
    if isinstance(value,float) and math.isnan(value):return None
    return value


def _days(values):
    result=[]
    for value in values:
        stamp=pd.Timestamp(value)
        if stamp.tzinfo is not None or pd.isna(stamp) or stamp!=stamp.normalize():raise ValueError('Invalid source session label')
        result.append(stamp)
    if len(result)!=len(set(result)):raise ValueError('Duplicate source session label')
    return sorted(result)


def _asset_records(frame):
    if not isinstance(frame,pd.DataFrame) or not set(ASSET_COLUMNS)<=set(frame):raise ValueError('Incomplete asset observations')
    if 'provider_asset_id' in frame and frame.market.eq('us').any():
        from .price_contract import validate_us_asset_identities
        validate_us_asset_identities(_native(frame.to_dict('records')))
    if 'observed_at' in frame and frame.duplicated(['market','symbol']).any():
        # A retry may return an older inactive observation last. Resolve only
        # timestamped snapshots, after checking same-snapshot ownership.
        stamps=pd.to_datetime(frame.observed_at,utc=True,errors='raise',format='mixed')
        latest=stamps.groupby([frame.market,frame.symbol]).transform('max')
        frame=frame[latest.isna() | stamps.eq(latest)]
    projected=frame[metadata_columns(frame,ASSET_COLUMNS,ASSET_METADATA)].drop_duplicates()
    if projected.duplicated(['market','symbol']).any():
        raise ValueError('Conflicting asset observations at the same snapshot')
    return _native(projected.to_dict('records'))


def _part(batch,market,days,action_start):
    if not isinstance(batch,MarketBatch) or batch.market!=market or _days(batch.completed_sessions)!=days:raise ValueError('Incomplete required market session coverage')
    if batch.provenance.get('actions_complete') is not True or batch.provenance.get('benchmarks_complete') is not True:raise ValueError('Incomplete required actions/benchmarks')
    frame=normalize_frame_metadata(batch.bars,BAR_METADATA)
    required=set(RAW_COLUMNS)-{'source','reference_previous_close'}
    if frame.empty or not required<=set(frame):raise ValueError('Incomplete raw bars')
    labels=[]
    for value in frame.session_date:
        stamp=pd.Timestamp(value)
        if stamp.tzinfo is not None or pd.isna(stamp) or stamp!=stamp.normalize():raise ValueError('Invalid raw bar session label')
        labels.append(str(stamp.date()))
    frame['session_date']=labels
    expected={str(d.date()) for d in days}
    # Overlapping source pages may repeat a complete observation. Include
    # every column, including lineage; conflicting duplicates still fail.
    if frame.duplicated(['market','symbol','session_date']).any():
        frame=frame.drop_duplicates()
    if set(frame.session_date)!=expected or set(frame.market)!={market} or frame.duplicated(['market','symbol','session_date']).any():raise ValueError('Raw bar identity/session mismatch')
    for symbol in BENCHMARKS[market]:
        benchmark=frame[frame.symbol==symbol]
        if set(benchmark.session_date)!=expected:raise ValueError('Incomplete required benchmark bars')
        if (benchmark[['open','high','low','close']].isna().any().any()
                or (benchmark[['open','low','close']]<=0).any().any()
                or (benchmark.high<benchmark[['open','low','close']].max(axis=1)).any()
                or (benchmark.low>benchmark[['open','close']].min(axis=1)).any()):
            raise ValueError('Invalid required benchmark OHLC')
    if 'source' not in frame:frame['source']='provider'
    if 'reference_previous_close' not in frame:frame['reference_previous_close']=None
    provenance=dict(batch.provenance)
    if market=='us' and frame.source.eq('alpaca').any():
        query=provenance.get('alpaca_query') or batch.bars.attrs.get('alpaca_query')
        if (not isinstance(query,dict) or not {'symbols','start','end','asof'}<=query.keys()
                or query.get('adjustment')!='raw' or query.get('timeframe')!='1Day'
                or query.get('feed') not in ('sip','iex')):
            raise ValueError('Alpaca raw query provenance required before daily publication')
        provenance['alpaca_query']=query
        if batch.bars.attrs.get('alpaca_query',query)!=query:
            raise ValueError('Conflicting Alpaca raw queries')
        provenance['us_identity_checked']=True
    rows=_native(frame[metadata_columns(frame,RAW_COLUMNS,BAR_METADATA)].to_dict('records'))
    if market=='us' and provenance.get('us_identity_checked'):
        from .price_contract import validate_us_query
        validate_us_query(provenance.get('alpaca_query'),rows)
    supplements=frame.is_supplement.tolist() if 'is_supplement' in frame else [None]*len(rows)
    for row,supplementary in zip(rows,supplements):
        if supplementary is not None and not pd.isna(supplementary):
            supplementary=_native(supplementary)
            if type(supplementary) is not bool:raise ValueError('Invalid supplement lineage')
            row['is_supplement']=supplementary
        elif row['source']=='kis_etf_raw':row['is_supplement']=True
    rows.sort(key=lambda r:(r['session_date'],r['symbol']))
    return dict(market=market,sessions=sorted(expected),action_start=str(action_start.date()),bars=rows,
                assets=_asset_records(batch.assets),actions=_native(batch.actions),provenance=_native(provenance))


def _chunks(wanted,all_days):
    """Avoid wide API date spans when audit and recent repair dates are disjoint."""
    positions={day:n for n,day in enumerate(all_days)};chunk=[]
    for day in wanted:
        if chunk and (len(chunk)==20 or positions[day]!=positions[chunk[-1]]+1):
            yield chunk;chunk=[]
        chunk.append(day)
    if chunk:yield chunk


def _coverage_retry(part,queue):
    """Rotate attempted dates only when their US evidence is sufficient to decide."""
    coverage=part['provenance'].get('price_pair_coverage',{})
    sessions=set(part['sessions'])
    failed=(coverage.get('status')=='FAILED' or coverage.get('active_scope_error_code') or
        coverage.get('missing_raw_keys',0) or coverage.get('missing_split_keys',0))
    if failed:
        pending=sessions
    elif coverage.get('status_scope')=='CURRENT_ACTIVE_DIRECTORY_AND_OBSERVED_PAIRS':
        pending={key['session_date'] for key in coverage.get('unresolved_active_keys',[])}&sessions
        if coverage.get('status')!='COMPLETE' and not pending:pending=sessions
    else:
        # Historical/legacy summaries cannot certify that an active gap healed.
        return queue
    return [day for day in queue if day not in sessions]+sorted(pending)


def collect_delta(providers,prior_payload=None,bootstrap=None,now=None,
                  overlap_sessions=5,audit=False,reference_fetch=None,reference_sessions=6,kr_close=False,us_finalize=False):
    """Return the next uncommitted payload; callers publish ready before saving it.

    Recent overlap is 1..20 completed sessions. A weekly audit adds at most20
    historical sessions per market and advances only that authenticated cursor.
    Session requests are contiguous and at most20, including prolonged downtime.
    Inactive symbols remain in cumulative assets and future fetch universes.
    """
    if type(overlap_sessions) is not int or not 1<=overlap_sessions<=20:raise ValueError('Overlap must be one to twenty sessions')
    if type(reference_sessions) is not int or not 1<=reference_sessions<=6:raise ValueError('Reference window must be one to six sessions')
    if type(audit) is not bool:raise ValueError('Audit flag must be boolean')
    if (type(kr_close) is not bool or type(us_finalize) is not bool or
            sum((kr_close,us_finalize,audit))>1):raise ValueError('Invalid close collection mode')
    instant=pd.Timestamp(now if now is not None else datetime.now(timezone.utc))
    if instant.tzinfo is None:raise ValueError('Collection requires timezone-aware now')
    instant=instant.tz_convert('UTC')
    if prior_payload is not None:
        validate_payload(prior_payload)
        if pd.Timestamp(prior_payload['collected_at'])>instant:raise ValueError('Prior package collection is in the future')
        state=copy.deepcopy(prior_payload['state']);anchor=prior_payload['bootstrap_anchor_sha256']
        sequence=prior_payload['sequence']+1;previous=package_digest(prior_payload)
        if bootstrap is not None and _bootstrap_body(bootstrap)['anchor_sha256']!=anchor:raise ValueError('Bootstrap anchor mismatch')
    else:
        if bootstrap is None:raise ValueError('Verified bootstrap or prior package required')
        body=_bootstrap_body(bootstrap);state=copy.deepcopy({k:v for k,v in body.items() if k not in ('schema','anchor_sha256')})
        anchor=body['anchor_sha256'];sequence=1;previous=None
    if any(pd.Timestamp(d)>instant.tz_localize(None).normalize() for days in state['sessions'].values() for d in days):raise ValueError('Future bootstrap session rejected')
    if hasattr(providers,'begin_refresh'):providers.begin_refresh()
    if hasattr(providers,'load_session_evidence'):providers.load_session_evidence(copy.deepcopy(state['calendar_evidence']))
    universe={(a['market'],a['symbol']):a for a in state['assets']};parts=[];plans={};reference_days=[]
    state.setdefault('audit_cursor',{})
    audit_before=copy.deepcopy(state['audit_cursor'])
    legacy_queue='us_coverage_retry_sessions' not in state
    retry_queue=state.get('us_coverage_retry_sessions',[])
    if legacy_queue and prior_payload:
        for part in prior_payload['parts']:
            if part['market']=='us':retry_queue=_coverage_retry(part,retry_queue)
    markets=('kr',) if kr_close else ('us',) if us_finalize else MARKETS
    stage='calendar';market='all'
    try:
        original_state_bytes=len(_canonical(state));payload_bytes=original_state_bytes
        if payload_bytes>MAX_RAW_BYTES:raise ValueError('Package raw size limit exceeded')
        # Resolve all exchange/publication contracts before fetching any bars.
        for market in markets:
            known=_days(state['sessions'][market]);known_set=set(known)
            actual=_days(completed_sessions(market,known[0],now=instant))
            if any(d>instant.tz_localize(None).normalize() for d in actual):raise ValueError('Future provider session rejected')
            if hasattr(providers,'reconcile_sessions'):
                from .providers import KisTemporaryError,ProviderTransportError
                try:reconciled=_days(providers.reconcile_sessions(market,list(actual),list(known)))
                except (KisTemporaryError,ProviderTransportError):
                    if market!='kr' or not getattr(providers,'defer_temporary_kis',False):raise
                    plans[market]=(known,[])
                    print(json.dumps(dict(event='collection_deferred',market=market,reason='KIS_CALENDAR_DEFERRED')),flush=True)
                    continue
                if not set(reconciled)<=set(actual):raise ValueError('Calendar reconciliation added unexpected sessions')
                actual=reconciled
            published=actual
            if hasattr(providers,'published_sessions'):
                published=_days(providers.published_sessions(market,list(actual),now=instant))
                if not set(published)<=set(actual):raise ValueError('Publication policy added unexpected sessions')
            eligible=set(published)
            all_days=sorted(known_set|eligible)
            # Preserve authenticated history, but publication eligibility also
            # applies to overlap, audit and reference requests for known dates.
            wanted=eligible-known_set
            if not (kr_close or us_finalize):wanted.update(published[-overlap_sessions:])
            if market=='us':
                if us_finalize and legacy_queue:wanted.update(published[-1:])
                wanted.update([pd.Timestamp(day) for day in retry_queue if pd.Timestamp(day) in eligible][:overlap_sessions])
            if market=='kr':
                reference_scope=sorted(wanted) if kr_close else published
                reference_days=[str(d.date()) for d in reference_scope[-reference_sessions:]]
            if market in ('us','kr'):
                deferred=sorted(set(actual)-eligible)
                if deferred:
                    print(json.dumps(dict(event='collection_deferred',market=market,reason='PUBLICATION_WINDOW',
                        session_count=len(deferred),first_session=str(deferred[0].date()),
                        last_session=str(deferred[-1].date()))),flush=True)
            if audit:
                cursor=state['audit_cursor'].get(market,0)%len(all_days)
                audit_days=[]
                for day in all_days[cursor:cursor+20]:
                    if day not in eligible:break
                    audit_days.append(day)
                wanted.update(audit_days)
                state['audit_cursor'][market]=(cursor+len(audit_days))%len(all_days)
            plans[market]=(all_days,sorted(wanted))
        deferred_kr_days=set()
        for market in markets:
            all_days,wanted=plans[market];positions={d:n for n,d in enumerate(all_days)}
            for days in _chunks(wanted,all_days):
                position=positions[days[0]]
                action_start=all_days[position-1]+pd.Timedelta(days=1) if position else days[0]
                if market=='kr':
                    # KSD is keyed by record date; a later list_dt correction
                    # retains that old date even after daily bars move forward.
                    # Revisit recent records and carry older unresolved splits
                    # through the authenticated prior payload until relisting.
                    action_start=min(action_start,days[-1]-pd.Timedelta(days=90))
                    if prior_payload is not None:
                        for part in prior_payload['parts']:
                            if part['market']!='kr':continue
                            for action in part['actions']:
                                record=action.get('record_date')
                                if (action.get('provider')=='kis_ksd' and action.get('kind')=='split'
                                        and not action.get('effective_date') and record):
                                    label=pd.Timestamp(record)
                                    if label.tzinfo is None and label<=days[-1]:action_start=min(action_start,label)
                assets=pd.DataFrame([a for (m,_),a in universe.items() if m==market])
                stage='fetch'
                batch=providers.fetch_market_part(market,list(days),assets,audit=audit,action_start=action_start)
                stage='normalize'
                if isinstance(batch,MarketBatch) and batch.deferred_sessions:
                    deferred=set(_days(batch.deferred_sessions))
                    if market!='kr' or batch.market!=market or not deferred<=set(days):
                        raise ValueError('Unexpected deferred market sessions')
                    days=[day for day in days if day not in deferred]
                    if _days(batch.completed_sessions)!=days:
                        raise ValueError('Incomplete required market session coverage')
                    deferred_kr_days.update(deferred)
                    reason='KIS_TEMPORARY_ERROR' if batch.provenance.get('deferred_reason')=='KIS_TEMPORARY_ERROR' else 'KRX_EMPTY_BOARD'
                    print(json.dumps(dict(event='collection_deferred',market=market,reason=reason,
                        sessions=[str(day.date()) for day in sorted(deferred)])),flush=True)
                    if not days:continue
                part=_part(batch,market,days,action_start)
                if market=='us':retry_queue=_coverage_retry(part,retry_queue)
                stage='encode'
                payload_bytes+=len(_canonical(part))
                if payload_bytes>MAX_RAW_BYTES:raise ValueError('Package raw size limit exceeded')
                parts.append(part)
                for asset in part['assets']:
                    key=(asset['market'],asset['symbol'])
                    prior_asset=universe.get(key,{})
                    if market=='us' and prior_asset.get('observed_at') and asset.get('observed_at'):
                        if pd.to_datetime(asset['observed_at'],utc=True)<pd.to_datetime(prior_asset['observed_at'],utc=True):
                            continue
                    if market=='us' and asset.get('observed_at') and asset['observed_at']!=prior_asset.get('observed_at'):
                        # Never attach yesterday's provider ID to today's incomplete record.
                        prior_asset={k:v for k,v in prior_asset.items() if k not in ASSET_METADATA}
                    universe[key]={**prior_asset,**{k:v for k,v in asset.items() if v is not None}}
            if market=='kr' and deferred_kr_days:
                if market in audit_before:state['audit_cursor'][market]=audit_before[market]
                else:state['audit_cursor'].pop(market,None)
                # Keep already published history; absent new dates stay in the next run's gap set.
                known=set(_days(state['sessions'][market]))
                all_days=[day for day in all_days if day in known or day not in deferred_kr_days]
                deferred_labels={str(day.date()) for day in deferred_kr_days}
                reference_days=[day for day in reference_days if day not in deferred_labels]
            state['sessions'][market]=[str(d.date()) for d in all_days]
            state['watermarks'][market]=state['sessions'][market][-1]
    except Exception as exc:
        from .providers import ProviderError
        category='provider' if isinstance(exc,ProviderError) else 'validation' if isinstance(exc,ValueError) else 'other'
        raise ValueError(f'Required market collection failed (market={market}; stage={stage}; type={category})') from None
    if not legacy_queue or 'us' in markets or retry_queue:
        state['us_coverage_retry_sessions']=retry_queue
    state['assets']=sorted(universe.values(),key=lambda a:(a['market'],a['symbol']))
    state['calendar_evidence']=_native(copy.deepcopy(getattr(providers,'calendar_evidence',state['calendar_evidence'])))
    payload_bytes+=len(_canonical(state))-original_state_bytes+1024
    if payload_bytes>MAX_RAW_BYTES:raise ValueError('Required market collection failed')
    references=[];reference_errors=[]
    if reference_fetch is not None:
        for day in reference_days:
            for kind in ('daily','master'):
                for board in ('KOSPI','KOSDAQ'):
                    try:
                        response=_native(reference_fetch(board,day,kind))
                        if not isinstance(response,dict):raise ValueError('Reference response mapping required')
                        _json_tree(response)
                        retrieved=instant if now is not None else pd.Timestamp(datetime.now(timezone.utc))
                        record=dict(board=board,requested_date=day,kind=kind,payload=response,
                            retrieved_at=retrieved.isoformat().replace('+00:00','Z'))
                        size=len(_canonical(record))+1
                        if payload_bytes+size>MAX_RAW_BYTES:raise ValueError('Reference raw size limit exceeded')
                        references.append(record);payload_bytes+=size
                    except Exception:
                        if not reference_errors:reference_errors.append('KR_REFERENCE_COLLECTION_FAILED')
    finished=instant if now is not None else pd.Timestamp(datetime.now(timezone.utc))
    payload=dict(schema='price-delta-v1',stream_id='price-daily-v1',sequence=sequence,
        previous_package_sha256=previous,bootstrap_anchor_sha256=anchor,collected_at=finished.isoformat().replace('+00:00','Z'),
        state=state,parts=parts,reference_raw=references)
    if reference_errors:payload['reference_errors']=reference_errors
    return validate_payload(payload)
