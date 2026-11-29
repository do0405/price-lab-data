"""One authenticated, bounded OpenDART account budget for local/cloud collectors.

This control journal contains no API key or financial data. Missing, conflicting
or unconfirmed control state never grants a request. Provider errors can only
tighten the budget; reservations are charged even on transport failure.
"""
import base64
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import re
import time
import uuid

import requests

from .daily_delta_transport import _api
from .research_delta_codec import _canonical, _loads, sign_control, verify_control

PATH='/contents/.github/opendart-quota.json'
MAX_COUNT=2**63-1  # Wire bound, not an operator request allowance.
# Preserve the documented source-specific OpenDART shared pacing. Request
# frequency is independent of the removed operator daily-volume allowance.
INTERVAL=.5
ENDPOINTS=frozenset(('/api/corpCode.xml','/api/fnlttMultiAcnt.json','/api/list.json',
                     '/api/fnlttSinglAcntAll.json','/api/fnlttXbrl.xml','/api/xbrlTaxonomy.json'))


class QuotaDeferred(RuntimeError):
    pass


def instant(value):
    value=datetime.fromisoformat(value) if isinstance(value,str) else value
    if not isinstance(value,datetime) or value.utcoffset() is None:
        raise ValueError('Aware OpenDART quota clock required')
    return value.astimezone(timezone.utc)


def new_state(account,now):
    return dict(version='opendart-account-budget-v2',account=account,created_at=instant(now).isoformat(),
                buckets={},reservations={},next_slot=instant(now).isoformat(),blocked_until=None,revision=0)


def _bucket(clock):
    return (instant(clock).replace(second=0,microsecond=0)+timedelta(minutes=1)).isoformat()


def _upgrade(state):
    if state.get('version')=='opendart-account-budget-v1':
        state=copy.deepcopy(state);state['buckets']={}
        for clock in state['reservations'].values():
            end=_bucket(clock);state['buckets'][end]=state['buckets'].get(end,0)+1
        state['reservations']=dict(sorted(state['reservations'].items(),key=lambda x:(x[1],x[0]))[-256:])
        state['version']='opendart-account-budget-v2'
    return state


def validate(state,account):
    if (not re.fullmatch('[0-9a-f]{64}',account) or state.get('account')!=account):
        raise ValueError('OpenDART quota account binding mismatch')
    if (set(state)!=set(new_state(account,datetime.now(timezone.utc))) or
            state['version']!='opendart-account-budget-v2' or
            type(state['revision']) is not int or state['revision']<0 or
            not isinstance(state['reservations'],dict) or len(state['reservations'])>256 or
            not isinstance(state['buckets'],dict) or len(state['buckets'])>1444):
        raise ValueError('Invalid OpenDART quota state')
    instant(state['created_at']);instant(state['next_slot'])
    if state['blocked_until']:instant(state['blocked_until'])
    for rid,clock in state['reservations'].items():
        if not isinstance(rid,str) or str(uuid.UUID(rid))!=rid:raise ValueError('Invalid reservation identity')
        instant(clock)
    for clock,count in state['buckets'].items():
        instant(clock)
        if type(count) is not int or not 1<=count<=MAX_COUNT:raise ValueError('Invalid quota bucket')


def admit(state,account,rid,now):
    validate(state,account);now=instant(now)
    if str(uuid.UUID(rid))!=rid:raise ValueError('Invalid reservation identity')
    if now<instant(state['created_at']):raise ValueError('OpenDART quota clock regression')
    if state['blocked_until'] and instant(state['blocked_until'])>now:
        raise QuotaDeferred('OpenDART shared provider cooldown')
    if rid in state['reservations']:
        return state,instant(state['reservations'][rid])
    result=copy.deepcopy(state)
    result['reservations']={k:v for k,v in state['reservations'].items()
                            if instant(v)>now-timedelta(days=1)}
    # Retain bounded rolling usage statistics and recent retry IDs, without
    # an invented daily allowance. The provider's actual limits are authoritative.
    result['buckets']={k:v for k,v in state['buckets'].items() if instant(k)>now-timedelta(days=1)}
    slot=max(now,instant(state['next_slot']))
    if slot-now>timedelta(seconds=30):raise QuotaDeferred('OpenDART account pacing queue full')
    result['reservations'][rid]=slot.isoformat()
    result['reservations']=dict(sorted(result['reservations'].items(),key=lambda x:(x[1],x[0]))[-256:])
    bucket=_bucket(slot)
    if result['buckets'].get(bucket,0)>=MAX_COUNT:raise ValueError('OpenDART usage counter overflow')
    result['buckets'][bucket]=result['buckets'].get(bucket,0)+1
    result['next_slot']=(slot+timedelta(seconds=INTERVAL)).isoformat()
    result['revision']+=1
    return result,slot


def _read(account,token,key,now):
    try:remote=_api('GET',PATH,token=token,revalidate=True)
    except RuntimeError as exc:
        if 'HTTP 404' not in str(exc):raise
        history=_api('GET','/commits?path=.github%2Fopendart-quota.json&per_page=1',token=token)
        if not isinstance(history,list) or history:raise ValueError('Missing established OpenDART quota journal')
        return None,new_state(account,now)
    content=remote.get('content')
    if not isinstance(content,str) or len(content)>3*1024**2:raise ValueError('Invalid bounded quota journal')
    state=_upgrade(verify_control(_loads(base64.b64decode(content)),key))
    validate(state,account)
    return remote,state


def _write(remote,state,token,key):
    payload=dict(message='Update bounded OpenDART account budget',branch='main',
                 content=base64.b64encode(_canonical(sign_control(state,key))).decode())
    if remote:payload['sha']=remote['sha']
    response=_api('PUT',PATH,token=token,payload=payload)
    commit=response.get('commit',{}).get('sha')
    if not isinstance(commit,str) or not re.fullmatch('[0-9a-f]{40}',commit):
        raise ValueError('OpenDART reservation commit unconfirmed')
    confirmed=_api('GET',PATH+'?ref='+commit,token=token,revalidate=True)
    observed=verify_control(_loads(base64.b64decode(confirmed['content'])),key)
    if observed!=state:raise ValueError('OpenDART reservation readback mismatch')


def reserve(account,*,token,key,reservation_id=None,now=None):
    rid=reservation_id or str(uuid.uuid4())
    for attempt in range(8):
        clock=instant(now) if now is not None else datetime.now(timezone.utc)
        remote,state=_read(account,token,key,clock)
        proposed,slot=admit(state,account,rid,clock)
        if proposed==state and remote:return slot
        try:_write(remote,proposed,token,key)
        except RuntimeError:
            if attempt==7:raise
            time.sleep(.1*(attempt+1));continue
        return slot
    raise ValueError('OpenDART quota could not be confirmed')


def block(account,*,token,key,until):
    for attempt in range(8):
        remote,state=_read(account,token,key,datetime.now(timezone.utc))
        state['blocked_until']=max(instant(until),instant(state['blocked_until'])
                                  if state['blocked_until'] else instant(until)).isoformat()
        state['revision']+=1
        try:_write(remote,state,token,key);return
        except RuntimeError:
            if attempt==7:raise
            time.sleep(.1*(attempt+1))


class OpenDartHTTP:
    def __init__(self,*,api_key=None,token=None,key=None):
        self._secret=api_key or os.environ.get('OPENDART_API_KEY')
        self._token=token or os.environ.get('GITHUB_TOKEN')
        self._key=key or os.environ.get('PRICE_DATA_KEY')
        if not all((self._secret,self._token,self._key)):
            raise ValueError('Shared OpenDART credential/quota authentication unavailable')
        self._account=hashlib.sha256(('price-lab:opendart:'+self._secret).encode()).hexdigest()

    def get(self,endpoint,params):
        if endpoint not in ENDPOINTS or not isinstance(params,dict) or 'crtfc_key' in params:
            raise ValueError('Registered OpenDART endpoint and secret-free parameters required')
        slot=reserve(self._account,token=self._token,key=self._key)
        delay=(slot-datetime.now(timezone.utc)).total_seconds()
        if delay>0:time.sleep(delay)
        # A transport error is charged and left to the resumable collector.
        # Never expose the keyed URL through a requests exception or redirect.
        try:
            with requests.get('https://opendart.fss.or.kr'+endpoint,
                    params={**params,'crtfc_key':self._secret},timeout=(15,60),
                    allow_redirects=False,stream=True) as response:
                if response.status_code==429:
                    retry_until=_retry_until(response.headers.get('Retry-After'),default_seconds=60)
                    block(self._account,token=self._token,key=self._key,
                          until=retry_until)
                    raise QuotaDeferred('OpenDART HTTP 429 shared cooldown')
                if response.status_code!=200:raise RuntimeError('OpenDART HTTP status '+str(response.status_code))
                retry_after=response.headers.get('Retry-After')
                pieces=[];size=0
                for chunk in response.iter_content(1024*1024):
                    size+=len(chunk)
                    if size>64*1024**2:raise ValueError('OpenDART response exceeds 64MiB')
                    pieces.append(chunk)
                body=b''.join(pieces)
        except requests.RequestException:raise RuntimeError('OpenDART transport failed; reservation retained') from None
        captured=datetime.now(timezone.utc)
        if body.lstrip().startswith(b'{'):
            try:status=json.loads(body).get('status')
            except (ValueError,AttributeError):status=None
            if status=='020':
                block(self._account,token=self._token,key=self._key,
                      until=_retry_until(retry_after,default_seconds=3600,now=captured))
                raise QuotaDeferred('OpenDART status 020 shared cooldown')
        elif body.lstrip().startswith(b'<') and re.search(br'<status>\s*020\s*</status>',body):
            block(self._account,token=self._token,key=self._key,
                  until=_retry_until(retry_after,default_seconds=3600,now=captured))
            raise QuotaDeferred('OpenDART XML status 020 shared cooldown')
        return body,captured


def _retry_until(value,*,default_seconds,now=None):
    from email.utils import parsedate_to_datetime
    now=now or datetime.now(timezone.utc)
    if value:
        try:
            if re.fullmatch('[0-9]+',str(value)):
                return now+timedelta(seconds=int(value))
            return max(now,instant(parsedate_to_datetime(value)))
        except (ValueError,TypeError,OverflowError):pass
    # A bounded retry probe, not a claim that the provider resets after this wait.
    return now+timedelta(seconds=default_seconds)
