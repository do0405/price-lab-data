"""US split companion evidence and bounded KR comparisons; no DB dependency."""
from collections import defaultdict, deque
from datetime import date, datetime, time, timedelta, timezone
import math
from zoneinfo import ZoneInfo


# Conservative exclusions shared by the SIP tapes for daily aggregates. A
# condition combination can exclude price or volume; unknown conditions never
# prove absence. See Alpaca Market Data FAQ, "How are bars aggregated?".
_DAILY_PRICE_EXCLUSIONS=frozenset(('C','H','I','M','N','Q','R','T','U','V','7'))
_DAILY_VOLUME_EXCLUSIONS=frozenset(('M','Q','9'))
_MAX_TRADE_GAP_PROBES=128


def _day(value):
    return str(value)[:10]


def _number(value):
    if value is None:
        return None
    number=float(value)
    return number if math.isfinite(number) and number>=0 else None


def checked_page_token(payload, seen):
    """Only an explicit null closes a successful market data response."""
    if not isinstance(payload,dict) or 'next_page_token' not in payload:
        raise ValueError('Missing Alpaca page token')
    token=payload['next_page_token']
    if token is not None:
        if not isinstance(token,str) or not token.strip() or token in seen:
            raise ValueError('Repeated or invalid page token')
        seen.add(token)
    return token


def _trade_gap_statuses(proof,symbols,days):
    requested=set(symbols)
    observed={symbol:{day:[] for day in days} for symbol in symbols}
    pages=proof.get('pages')
    unconfirmed={symbol:{day:'UNCONFIRMED' for day in days} for symbol in symbols}
    if proof.get('complete') is not True or not isinstance(pages,list) or not pages:
        return unconfirmed
    seen=set()
    try:
        for i,page in enumerate(pages):
            if (checked_page_token(page,seen) is None)!=(i==len(pages)-1):
                return unconfirmed
    except ValueError:
        return unconfirmed
    for page in proof['pages']:
        records=page.get('trades')
        if not isinstance(records,dict) or set(records)-requested:
            raise ValueError('Invalid trade gap response')
        for symbol,trades in records.items():
            if not isinstance(trades,list):raise ValueError('Invalid trade gap records')
            for trade in trades:
                stamp=datetime.fromisoformat(trade['t'].replace('Z','+00:00'))
                if stamp.tzinfo is None:raise ValueError('Trade timestamp requires timezone')
                day=stamp.astimezone(ZoneInfo('America/New_York')).date().isoformat()
                if day<days[0] or day>days[-1]:raise ValueError('Trade outside gap range')
                conditions=trade.get('c');price=trade.get('p');volume=trade.get('s')
                if (not isinstance(conditions,list) or any(not isinstance(c,str) for c in conditions)
                        or any(type(v) not in (int,float) or not math.isfinite(v) or v<0 for v in (price,volume))):
                    raise ValueError('Invalid trade gap observation')
                if day in observed[symbol]:
                    observed[symbol][day].append((price>0 and not _DAILY_PRICE_EXCLUSIONS.intersection(conditions),
                        volume>0 and not _DAILY_VOLUME_EXCLUSIONS.intersection(conditions)))
    result={}
    for symbol,observations in observed.items():
        result[symbol]={}
        for day,records in observations.items():
            if not records:status='NO_SIP_TRADES'
            elif not any(price for price,_ in records) or not any(volume for _,volume in records):
                status='NO_AGGREGATABLE_OHLCV'
            else:status='POTENTIAL_BAR_GAP'
            result[symbol][day]=status
    return result


def _audit_active_us_scope(alpaca,batch,query,selected,days,raw_keys,split_keys,coverage):
    directory=batch.provenance.get('us_active_directory')
    if not isinstance(directory,dict) or query.get('feed')!='sip' or not query.get('asof'):
        return
    active=set(directory['symbols']);requested=set(selected)
    if not active or not active<=requested:raise ValueError('Invalid active directory scope')
    labels=sorted(_day(d) for d in days);observed=raw_keys|split_keys
    active_gaps={(symbol,day) for symbol in active for day in labels if (symbol,day) not in observed}
    historical_keys=sum(1 for symbol in requested-active for day in labels if (symbol,day) not in observed)
    empty=requested-{symbol for symbol,day in observed}
    unresolved=set(active_gaps);confirmed={};proofs=[];attempts=0
    cutoff=datetime.now(timezone.utc)-timedelta(minutes=15)
    final_days={day for day in labels if datetime.combine(date.fromisoformat(day)+timedelta(days=1),
        time.min,ZoneInfo('America/New_York')).astimezone(timezone.utc)<=cutoff}
    deferred={(symbol,day) for symbol,day in active_gaps if day not in final_days}
    ready=active_gaps-deferred;groups=defaultdict(list)
    for symbol in sorted({symbol for symbol,day in ready}):
        runs=[];run=[]
        for day in labels:
            if (symbol,day) in ready:
                run.append(day)
            elif run:
                runs.append(run)
                run=[]
        if run:runs.append(run)
        for run in runs:groups[tuple(run)].append(symbol)
    pending=deque((symbols[i:i+100],list(run)) for run,symbols in sorted(groups.items())
        for i in range(0,len(symbols),100))
    while pending and attempts<_MAX_TRADE_GAP_PROBES:
        symbols,run=pending.popleft();attempts+=1
        try:
            proof=alpaca.fetch_daily_trade_gap(symbols,run,asof=query['asof'],feed=query['feed'])
            if any(proof['query'].get(k)!=value for k,value in
                   dict(symbols=','.join(symbols),asof=query['asof'],feed=query['feed']).items()):
                raise ValueError('Trade evidence query differs from bar coverage')
            statuses=_trade_gap_statuses(proof,symbols,run)
            proofs.append(dict(symbols=symbols,sessions=run,**proof,day_status=statuses))
            # A truncated multi-symbol response cannot confirm absent symbols.
            # Subdivide only that scope; every confirmed result uses all pages.
            if not proof.get('complete') and not proof.get('deferred_reason') and len(symbols)>1:
                middle=len(symbols)//2
                pending.append((symbols[:middle],run));pending.append((symbols[middle:],run))
            for symbol,day_status in statuses.items():
                for day,status in day_status.items():
                    if status in ('NO_SIP_TRADES','NO_AGGREGATABLE_OHLCV'):
                        unresolved.discard((symbol,day));confirmed[status]=confirmed.get(status,0)+1
        except Exception:
            proofs.append(dict(symbols=symbols,sessions=run,error_code='TRADE_GAP_PROBE_FAILED'))
    batch.provenance['us_trade_gap_evidence']=proofs
    pair_gaps=raw_keys^split_keys;incomplete=bool(pair_gaps or unresolved)
    status='INCOMPLETE' if pair_gaps or unresolved-deferred else 'DEFERRED' if deferred else 'COMPLETE'
    coverage.update(requested_scope_status='INCOMPLETE' if pair_gaps or empty else 'COMPLETE',
        status_scope='CURRENT_ACTIVE_DIRECTORY_AND_OBSERVED_PAIRS',
        status=status,incomplete=incomplete,
        active_symbols=len(active),historical_symbols=len(requested-active),
        active_empty_symbols=len(empty&active),historical_empty_symbols=len(empty-active),
        active_unobserved_session_keys=len(active_gaps),historical_unobserved_session_keys=historical_keys,
        no_sip_trade_keys=confirmed.get('NO_SIP_TRADES',0),
        no_aggregatable_ohlcv_keys=confirmed.get('NO_AGGREGATABLE_OHLCV',0),
        unresolved_active_session_keys=len(unresolved),deferred_active_session_keys=len(deferred),trade_gap_probes=attempts,
        deferred_reason='SIP_DAY_NOT_FINAL' if deferred else None,
        unresolved_active_keys=[dict(symbol=symbol,session_date=day) for symbol,day in sorted(unresolved)])


def _collect_us(providers,batch,selected,days,observed,full):
    from .providers import ProviderError
    frame=batch.bars
    query=frame.attrs.get('alpaca_query') or batch.provenance.get('alpaca_query') or {}
    if query.get('adjustment','raw')!='raw':raise ProviderError('US split companion requires canonical raw bars')
    feed=str(query.get('feed',getattr(providers.alpaca,'feed','unknown')))
    source='alpaca:'+feed+':split'
    kwargs=dict(adjustment='split')
    if query.get('asof') is not None:kwargs['asof']=query['asof']
    if query.get('batch_size') is not None:kwargs['batch_size']=query['batch_size']
    coverage=dict(mode='full' if full else 'sampled',status='FAILED',incomplete=True,symbols=len(selected),observed_at=observed)
    batch.provenance['price_pair_coverage']=coverage
    try:
        if query.get('feed') is not None and query['feed']!=getattr(providers.alpaca,'feed',None):
            raise ProviderError('US split companion feed differs from raw query')
        evidence=providers.alpaca.fetch_bars('us',selected,days,**kwargs)
        split_query=evidence.attrs.get('alpaca_query') or {}
        for key in ('timeframe','start','end','feed','asof'):
            if key in query and key in split_query and query[key]!=split_query[key]:
                raise ProviderError('US split companion query differs from raw query')
        if split_query.get('adjustment','split')!='split':raise ProviderError('US split companion adjustment differs')
        if not evidence.empty and not {'symbol','session_date'}<=set(evidence.columns):
            raise ProviderError('US split companion keys missing')
        raw={};split={};wanted={_day(d) for d in days};selected_set=set(selected)
        for values,records in ((raw,frame.to_dict('records')),(split,evidence.to_dict('records'))):
            for record in records:
                if record['symbol'] not in selected_set:
                    if values is split:raise ProviderError('US split companion has unexpected symbol')
                    continue
                key=(record['symbol'],_day(record['session_date']))
                if key[1] not in wanted:raise ProviderError('US split companion has unexpected session')
                if key in values:raise ProviderError('US split companion has duplicate key')
                values[key]=record
        raw_keys=set(raw);split_keys=set(split);paired=raw_keys&split_keys
        no_keys=set(selected)-{s for s,d in raw_keys|split_keys}
        missing_raw=split_keys-raw_keys;missing_split=raw_keys-split_keys
        incomplete=bool(missing_raw or missing_split or no_keys)
        # Keep exact source query and row pairs for derived certification in the
        # unpublished ingest transaction. Missing scope stays honest evidence.
        batch.provenance['unit_pair_scopes']=dict(raw_scope=query,split_scope=split_query)
        batch.provenance['unit_pair_evidence']=[dict(raw={**raw[key],'session_date':key[1]},
            split={**split[key],'session_date':key[1]})
            for key in sorted(paired)]
        coverage.update(status='INCOMPLETE' if incomplete else 'COMPLETE',incomplete=incomplete,
            raw_keys=len(raw_keys),split_keys=len(split_keys),paired_keys=len(paired),
            missing_raw_keys=len(missing_raw),missing_split_keys=len(missing_split),empty_symbols=len(no_keys))
        if full:
            try:_audit_active_us_scope(providers.alpaca,batch,query,selected,days,raw_keys,split_keys,coverage)
            except Exception:
                coverage.update(requested_scope_status=coverage['status'],status='INCOMPLETE',
                    incomplete=True,active_scope_error_code='ACTIVE_SCOPE_AUDIT_FAILED')
        anchors={}
        for symbol,day in sorted(paired):anchors[symbol]=split[(symbol,day)]
        rows=[]
        keys=raw_keys|split_keys|{(symbol,_day(days[-1])) for symbol in no_keys}
        for symbol,day in sorted(keys):
            item=dict(kind='us_split',market='us',symbol=symbol,session_date=day,source=source,
                observed_at=observed,status='AVAILABLE' if (symbol,day) in paired else 'UNAVAILABLE')
            original=raw.get((symbol,day))
            if original is not None:
                item.update({f'raw_{field}_at_collection':_number(original.get(field)) for field in ('close','volume','turnover')})
            if (symbol,day) in split:
                row=split[(symbol,day)]
                item.update({field:_number(row.get(field)) for field in ('open','high','low','close','volume','turnover','vwap')})
            if symbol in anchors:
                anchor=anchors[symbol]
                item.update(anchor_date=_day(anchor['session_date']),anchor_close=_number(anchor.get('close')))
            rows.append(item)
        return rows
    except Exception:
        # Companion evidence is optional for raw-price availability. Fail closed
        # on the adjusted leg while preserving every otherwise valid raw key.
        coverage.update(status='FAILED',incomplete=True,error_code='SPLIT_COMPANION_FAILED')
        if full:
            originals={};selected_set=set(selected);wanted={_day(d) for d in days}
            for original in frame.to_dict('records'):
                key=(original['symbol'],_day(original['session_date']))
                if key[0] in selected_set and key[1] in wanted:originals[key]=original
            no_keys=selected_set-{symbol for symbol,day in originals}
            coverage.update(raw_keys=len(originals),split_keys=0,paired_keys=0,missing_raw_keys=0,
                missing_split_keys=len(originals),empty_symbols=len(no_keys))
            keys=set(originals)|{(symbol,_day(days[-1])) for symbol in no_keys}
            rows=[]
            for symbol,day in sorted(keys):
                item=dict(kind='us_split',market='us',symbol=symbol,session_date=day,
                    source=source,observed_at=observed,status='UNAVAILABLE')
                original=originals.get((symbol,day))
                if original is not None:
                    item.update({f'raw_{field}_at_collection':_number(original.get(field)) for field in ('close','volume','turnover')})
                rows.append(item)
            return rows
        return [dict(kind='us_split',market='us',symbol=symbol,session_date=_day(days[-1]),
            source=source,observed_at=observed,status='UNAVAILABLE') for symbol in selected]


def collect_observations(providers, batch, *, max_symbols=None):
    """Acquire every US companion by default; explicit limits retain sampling.

    Companion failures retain UNAVAILABLE records and failed/incomplete coverage
    without withholding valid raw bars. Missing exact keys are also explicit.
    Bounded comparisons retain safe failure records. Available US observations
    carry a common local anchor for later comparison.
    """
    if batch.market not in ('us','kr'):
        return []
    full=batch.market=='us' and max_symbols is None
    query=(batch.bars.attrs.get('alpaca_query') or batch.provenance.get('alpaca_query') or {}) if full else {}
    if batch.bars.empty and not (full and query.get('symbols')):return []
    if max_symbols is None and not full:max_symbols=3
    if max_symbols is not None and (isinstance(max_symbols,bool) or not isinstance(max_symbols,int) or not 1<=max_symbols<=10):
        raise ValueError('Validation sample limit must be between one and ten')
    frame=batch.bars
    if batch.market=='kr' and 'source' in frame:
        frame=frame[frame.source=='krx']
    available=sorted(set(frame.symbol)) if 'symbol' in frame else []
    if full:
        available=sorted(set(available)|set(query.get('symbols',[])))
    days=sorted(batch.completed_sessions)
    if not available or not days:
        return []
    if full:selected=available
    else:
        preferred=['SPY','QQQ'] if batch.market=='us' else ['005930']
        selected=[s for s in preferred if s in available][:max_symbols]
        rest=[s for s in available if s not in selected]
        # A deterministic session-dependent rotation expands coverage on later runs.
        offset=sum(ord(c) for c in _day(days[-1])) % len(rest) if rest else 0
        selected+=(rest[offset:]+rest[:offset])[:max_symbols-len(selected)]
    observed=datetime.now(timezone.utc).isoformat()
    if batch.market=='us':return _collect_us(providers,batch,selected,days,observed,full)
    kind='kr_kis_raw';source='kis:raw:unadjusted'
    try:
        import pandas as pd
        samples=[]
        for symbol in selected:
            try:
                value=providers.kis.fetch_stock_bars([symbol],days)
                if not value.empty:samples.append(value)
            except Exception:pass
        evidence=pd.concat(samples,ignore_index=True) if samples else pd.DataFrame(columns=['symbol','session_date'])
        # Preserve the previous last-row selection for each key while scanning
        # the sampled KRX input only once, independent of the number of KIS bars.
        raw_by_key={(record['symbol'],_day(record['session_date'])):record
                    for record in frame.loc[frame.symbol.isin(selected)].to_dict('records')}
        rows=[]
        for symbol in selected:
            sample=evidence[evidence.symbol==symbol].sort_values('session_date')
            if sample.empty:
                rows.append(dict(kind=kind,market=batch.market,symbol=symbol,session_date=_day(days[-1]),source=source,observed_at=observed,status='UNAVAILABLE'))
                continue
            for row in sample.to_dict('records'):
                item=dict(kind=kind,market=batch.market,symbol=symbol,session_date=_day(row['session_date']),
                          source=source,observed_at=observed,status='AVAILABLE')
                original=raw_by_key.get((symbol,item['session_date']))
                if original is not None:
                    item.update({f'raw_{field}_at_collection':_number(original.get(field)) for field in ('close','volume','turnover')})
                item.update({field:_number(row.get(field)) for field in ('open','high','low','close','volume','turnover')})
                rows.append(item)
        return rows
    except Exception:
        return [dict(kind=kind,market=batch.market,symbol=symbol,session_date=_day(days[-1]),
                     source=source,observed_at=observed,status='UNAVAILABLE') for symbol in selected]
