import base64
from datetime import datetime, timedelta, timezone
import uuid

import pytest

from price_lab import opendart_quota as q


NOW = datetime(2026, 11, 29, 10, tzinfo=timezone.utc)
ACCOUNT = 'a' * 64


def test_rolling_budget_pacing_and_account_binding():
    state = q.new_state(ACCOUNT, NOW)
    state, slot = q.admit(state, ACCOUNT, str(uuid.uuid4()), NOW)
    second, next_slot = q.admit(state, ACCOUNT, str(uuid.uuid4()), NOW)
    assert next_slot-slot==timedelta(seconds=.5)
    assert len(second['reservations']) == 2
    with pytest.raises(ValueError, match='account'):
        q.admit(state, 'b'*64, str(uuid.uuid4()), NOW)


def test_uncertain_reservation_is_idempotent_and_first_day_has_no_operator_cap():
    state = q.new_state(ACCOUNT, NOW)
    rid = str(uuid.uuid4())
    state, slot = q.admit(state, ACCOUNT, rid, NOW)
    again, repeated_slot = q.admit(state, ACCOUNT, rid, NOW)
    assert again == state and repeated_slot == slot
    for count in (500,19000,20000):
        state['buckets'] = {q._bucket(NOW):count}
        allowed,_=q.admit(state,ACCOUNT,str(uuid.uuid4()),NOW)
        assert sum(allowed['buckets'].values())==count+1
    expired, _ = q.admit(state, ACCOUNT, str(uuid.uuid4()), NOW+timedelta(days=1, minutes=1, seconds=1))
    assert len(expired['reservations']) == 1


def test_observed_provider_cooldown_is_retained_without_operator_volume_cap():
    state=q.new_state(ACCOUNT,NOW-timedelta(days=2))
    state['blocked_until']=(NOW+timedelta(hours=1)).isoformat()
    with pytest.raises(q.QuotaDeferred):q.admit(state,ACCOUNT,str(uuid.uuid4()),NOW)
    state['blocked_until']=None
    state['buckets']={q._bucket(NOW-timedelta(hours=23)):20000}
    allowed,_=q.admit(state,ACCOUNT,str(uuid.uuid4()),NOW)
    assert sum(allowed['buckets'].values())==20001


def test_transport_disallows_unregistered_endpoints_and_secrets_in_parameters():
    http=q.OpenDartHTTP(api_key='s'*40,token='t',key='k')
    with pytest.raises(ValueError):http.get('/api/other.json',{})
    with pytest.raises(ValueError):http.get('/api/list.json',{'crtfc_key':'bad'})


def test_provider_limit_opens_shared_cooldown_before_error(monkeypatch):
    events=[]
    class Response:
        status_code=200
        headers={}
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def iter_content(self,*args):yield b'{"status":"020","message":"limit"}'
    monkeypatch.setattr(q,'reserve',lambda *a,**k:NOW)
    monkeypatch.setattr(q,'block',lambda *a,**k:events.append('blocked'))
    monkeypatch.setattr(q.requests,'get',lambda *a,**k:Response())
    http=q.OpenDartHTTP(api_key='s'*40,token='t',key='k')
    with pytest.raises(q.QuotaDeferred):http.get('/api/list.json',{})
    assert events==['blocked']


def test_uncertain_cas_write_recovers_same_reservation(monkeypatch):
    store={}; writes=[]
    key=base64.urlsafe_b64encode(b'k'*32).decode()
    def api(method,path,**kwargs):
        if method=='GET' and path.startswith('/commits?'):return []
        if method=='GET':
            if not store:raise RuntimeError('HTTP 404')
            return dict(content=store['content'],sha='blob')
        writes.append(1)
        store.update(content=kwargs['payload']['content'])
        raise RuntimeError('write outcome unknown')
    monkeypatch.setattr(q,'_api',api)
    monkeypatch.setattr(q.time,'sleep',lambda x:None)
    slot=q.reserve(ACCOUNT,token='token',key=key,now=NOW)
    assert slot==NOW and len(writes)==1
    state=q.verify_control(q._loads(base64.b64decode(store['content'])),key)
    assert len(state['reservations'])==1


def test_deleted_established_journal_never_resets_budget(monkeypatch):
    def api(method,path,**kwargs):
        if path.startswith('/commits?'):return [dict(sha='old')]
        raise RuntimeError('HTTP 404')
    monkeypatch.setattr(q,'_api',api)
    with pytest.raises(ValueError,match='established'):
        q.reserve(ACCOUNT,token='t',key='k',now=NOW)


def test_compaction_preserves_totals_but_bounds_retry_receipts():
    state=q.new_state(ACCOUNT,NOW-timedelta(days=2))
    for index in range(700):
        state,_=q.admit(state,ACCOUNT,str(uuid.uuid4()),NOW+timedelta(seconds=index))
    assert len(state['reservations'])==256 and sum(state['buckets'].values())==700
    assert len(q._canonical(state))<40000
    old=q.new_state(ACCOUNT,NOW);old.pop('buckets');old['version']='opendart-account-budget-v1'
    old['reservations']={str(uuid.uuid4()):NOW.isoformat() for _ in range(300)}
    upgraded=q._upgrade(old)
    assert sum(upgraded['buckets'].values())==300 and len(upgraded['reservations'])==256


def test_actual_retry_after_is_honored_and_unspecified_wait_is_only_a_probe():
    assert q._retry_until('120',default_seconds=60,now=NOW)==NOW+timedelta(seconds=120)
    assert q._retry_until('Sun, 29 Nov 2026 10:30:00 GMT',default_seconds=60,now=NOW)==NOW+timedelta(minutes=30)
    assert q._retry_until(None,default_seconds=60,now=NOW)==NOW+timedelta(seconds=60)
