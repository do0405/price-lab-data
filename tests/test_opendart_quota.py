import base64
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
import hashlib
import uuid

import pytest

from price_lab import opendart_quota as q


NOW = datetime(2026, 11, 29, 10, tzinfo=timezone.utc)
ACCOUNT = 'a' * 64
KEY = base64.urlsafe_b64encode(b'k' * 32).decode()


class Response:
    def __init__(self, status=200, body=b'{"status":"000"}', **headers):
        self.status_code = status
        self.body = body
        self.headers = headers

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def iter_content(self, *args):
        yield self.body


class SharedJournal:
    """One GitHub Contents CAS store for independent local and Actions clients."""
    def __init__(self, monkeypatch):
        self.elapsed = 0
        self.remote = None
        self.history = {}
        self.commits = 0
        self.sends = []
        self.response = Response()
        self.after_write = None
        self.before_write = None
        self.before_send = None
        self.deleted_history = False
        monkeypatch.setattr(q, '_api', self.api)
        monkeypatch.setattr(q.time, 'monotonic', lambda: self.elapsed)
        monkeypatch.setattr(q.time, 'sleep', self.advance)
        monkeypatch.setattr(q.requests, 'get', self.send)

    def advance(self, delay):
        self.elapsed += delay

    def clock(self):
        return NOW + timedelta(seconds=int(self.elapsed))

    def api(self, method, path, *, token, payload=None, revalidate=False, include_date=False):
        if method == 'GET':
            if path.startswith('/commits?'):
                result = [dict(sha='old')] if self.deleted_history else []
            else:
                ref = path.partition('?ref=')[2]
                result = self.history.get(ref) if ref else self.remote
                if result is None:
                    raise RuntimeError('HTTP 404')
            return (result, format_datetime(self.clock(), usegmt=True)) if include_date else result
        if self.before_write:
            self.before_write()
        if payload.get('sha') != (self.remote or {}).get('sha'):
            raise RuntimeError('HTTP 409')
        self.commits += 1
        commit = f'{self.commits:040x}'
        self.remote = dict(content=payload['content'], sha=hashlib.sha1(payload['content'].encode()).hexdigest())
        self.history[commit] = self.remote
        if self.after_write:
            self.after_write()
        return dict(commit=dict(sha=commit))

    def state(self):
        return q.verify_control(q._loads(base64.b64decode(self.remote['content'])), KEY)

    def client(self, role):
        return q.OpenDartHTTP(api_key='s' * 40, token=role, key=KEY)

    def send(self, url, *, params, **options):
        if self.before_send:
            self.before_send()
        self.sends.append((params.get('request'), self.elapsed))
        if isinstance(self.response, Exception):
            raise self.response
        return self.response


def test_batches_amortize_commits_and_serialize_local_and_actions(monkeypatch):
    journal = SharedJournal(monkeypatch)
    local = journal.client('local')
    actions = journal.client('actions')
    for _ in range(5):
        for client, other in ((local, actions), (actions, local)):
            client.get('/api/list.json', {})
            with pytest.raises(q.QuotaDeferred, match='batch'):
                other.get('/api/list.json', {})
            for _ in range(9):
                client.get('/api/list.json', {})
            client.close()
    assert len(journal.sends) == 100
    assert all(b[1] - a[1] >= .5 for a, b in zip(journal.sends, journal.sends[1:]))
    assert journal.commits == 20
    assert sum(journal.state()['buckets'].values()) == 100


def test_actions_fetcher_uses_the_same_journal_and_releases_at_batch_close(monkeypatch):
    from price_lab import market_reference_pipeline as pipeline
    from price_lab import market_reference_sources as sources

    journal = SharedJournal(monkeypatch)
    local = journal.client('local')
    cloud = pipeline.Fetcher(credentials=dict(OPENDART_API_KEY='s'*40, GITHUB_TOKEN='actions', PRICE_DATA_KEY=KEY))
    task = sources.task('DART_MASTER')
    local.get('/api/list.json', {})
    assert cloud(task)[0] == 429
    local.close()
    assert cloud(task)[0] == 200
    cloud.close()
    assert journal.state()['lease'] is None
    assert journal.commits == 4 and len(journal.sends) == 2


@pytest.mark.parametrize('response, seconds', [
    (Response(429, **{'Retry-After': '120'}), 120),
    (Response(body=b'{"status":"020"}'), 3600),
    (Response(body=b'<result><status>020</status></result>', **{'Retry-After': '180'}), 180),
])
def test_limit_abandons_unused_reservations_and_blocks_both_clients(monkeypatch, response, seconds):
    journal = SharedJournal(monkeypatch)
    local = journal.client('local')
    actions = journal.client('actions')
    journal.response = response
    journal.before_send = lambda: _assert_busy(actions)
    with pytest.raises(q.QuotaDeferred, match='shared cooldown'):
        local.get('/api/corpCode.xml', {})
    journal.before_send = None
    blocked_until = q.instant(journal.state()['blocked_until'])
    assert blocked_until >= NOW + timedelta(seconds=seconds)
    assert journal.state()['lease'] is None
    journal.advance(seconds - 1)
    for client in (local, actions):
        with pytest.raises(q.QuotaDeferred, match='cooldown'):
            client.get('/api/list.json', {})
    assert len(journal.sends) == 1 and journal.commits == 2
    journal.advance(3)
    journal.response = Response()
    actions.get('/api/list.json', {})
    assert len(journal.sends) == 2


def _assert_busy(client):
    with pytest.raises(q.QuotaDeferred, match='batch'):
        client.get('/api/list.json', {})


def test_compare_and_swap_conflict_grants_only_the_other_client(monkeypatch):
    journal = SharedJournal(monkeypatch)
    local = journal.client('local')
    actions = journal.client('actions')

    def race():
        journal.before_write = None
        actions.get('/api/list.json', {'request': 'actions'})

    journal.before_write = race
    _assert_busy(local)
    assert [name for name, _ in journal.sends] == ['actions']
    assert journal.commits == 1


def test_uncertain_reserve_and_release_recover_without_duplicates(monkeypatch):
    journal = SharedJournal(monkeypatch)
    local = journal.client('local')

    def lose_response():
        journal.after_write = None
        raise RuntimeError('write outcome unknown')

    journal.after_write = lose_response
    local.get('/api/list.json', {'request': 'first'})
    assert journal.commits == 1 and len(journal.state()['reservations']) == 1
    journal.after_write = lose_response
    local.close()
    assert journal.state()['lease'] is None
    assert journal.commits == 2 and len(journal.sends) == 1


def test_transport_error_consumes_permit_without_automatic_resend(monkeypatch, caplog):
    journal = SharedJournal(monkeypatch)
    local = journal.client('local')
    journal.response = q.requests.Timeout('private URL')
    with pytest.raises(RuntimeError, match='reservation retained') as exc:
        local.get('/api/list.json', {'request': 'lost'})
    assert 'private URL' not in str(exc.value)
    assert 'transport failed (Timeout)' in caplog.text and 'private URL' not in caplog.text
    assert len(journal.sends) == 1
    journal.response = Response()
    for index in range(9):
        local.get('/api/list.json', {'request': index})
    assert journal.commits == 1
    local.get('/api/list.json', {'request': 'next batch'})
    assert journal.commits == 3
    assert [name for name, _ in journal.sends].count('lost') == 1


def test_crashed_batch_expires_without_reusing_its_permits(monkeypatch):
    journal = SharedJournal(monkeypatch)
    interrupted = journal.client('local')
    actions = journal.client('actions')
    interrupted.get('/api/list.json', {})
    _assert_busy(actions)
    journal.advance(q.LEASE_SECONDS + 2)
    actions.get('/api/list.json', {})
    _assert_busy(interrupted)
    interrupted.close()
    assert journal.state()['lease'] is not None
    assert len(journal.sends) == 2 and journal.commits == 2
    assert sum(journal.state()['buckets'].values()) == 20


def test_deleted_established_journal_never_resets_budget(monkeypatch):
    journal = SharedJournal(monkeypatch)
    journal.deleted_history = True
    with pytest.raises(ValueError, match='established'):
        journal.client('local').get('/api/list.json', {})
    assert not journal.sends


@pytest.mark.parametrize('version', ['opendart-account-budget-v1', q.V2])
def test_legacy_journal_drains_and_migrates_without_resetting_usage(monkeypatch, version):
    journal = SharedJournal(monkeypatch)
    client = journal.client('local')
    state = q.new_state(client._account, NOW)
    state['version'] = version
    state.pop('lease')
    state['next_slot'] = (NOW + timedelta(seconds=.5)).isoformat()
    state['reservations'] = {str(uuid.uuid4()): NOW.isoformat()}
    state['buckets'] = {q._bucket(NOW): 20000}
    if version != q.V2:
        state.pop('buckets')
    content = base64.b64encode(q._canonical(q.sign_control(state, KEY))).decode()
    journal.remote = dict(sha='legacy', content=content)
    with pytest.raises(q.QuotaDeferred, match='legacy'):
        client.get('/api/list.json', {})
    journal.advance(90)
    client.get('/api/list.json', {})
    assert journal.state()['version'] == q.VERSION
    assert sum(journal.state()['buckets'].values()) == (20000 if version == q.V2 else 1) + 10
    assert len(journal.state()['reservations']) == 2 and journal.commits == 1


def test_failed_cooldown_write_keeps_batch_held_until_retry_is_confirmed(monkeypatch):
    journal = SharedJournal(monkeypatch)
    local = journal.client('local')
    actions = journal.client('actions')
    local.get('/api/list.json', {})

    def unavailable():
        raise RuntimeError('GitHub write unavailable')

    journal.before_write = unavailable
    journal.response = Response(429, **{'Retry-After': '120'})
    with pytest.raises(RuntimeError, match='unavailable'):
        local.get('/api/list.json', {})
    _assert_busy(actions)
    assert journal.state()['lease'] is not None
    journal.before_write = None
    local.close()
    with pytest.raises(q.QuotaDeferred, match='cooldown'):
        actions.get('/api/list.json', {})
    assert journal.commits == 2 and len(journal.sends) == 2


def test_transport_disallows_unregistered_endpoints_and_secrets_in_parameters():
    http = q.OpenDartHTTP(api_key='s'*40, token='t', key=KEY)
    with pytest.raises(ValueError):
        http.get('/api/other.json', {})
    with pytest.raises(ValueError):
        http.get('/api/list.json', {'crtfc_key': 'bad'})


def test_actual_retry_after_is_honored_and_unspecified_wait_is_only_a_probe():
    assert q._retry_until('120', default_seconds=60, now=NOW) == NOW + timedelta(seconds=120)
    assert q._retry_until('Sun, 29 Nov 2026 10:30:00 GMT', default_seconds=60, now=NOW) == NOW + timedelta(minutes=30)
    assert q._retry_until(None, default_seconds=60, now=NOW) == NOW + timedelta(seconds=60)
