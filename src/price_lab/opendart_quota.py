"""Shared, signed OpenDART batch reservations for local and Actions collectors."""

import base64
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
import logging
import os
import re
from threading import Lock
import time
import uuid

import requests

from .daily_delta_transport import _api
from .research_delta_codec import _canonical, _loads, sign_control, verify_control

PATH = '/contents/.github/opendart-quota.json'
LOG = logging.getLogger(__name__)
V2 = 'opendart-account-budget-v2'
VERSION = 'opendart-account-budget-v3'
MAX_COUNT = 2**63 - 1  # Wire bound.
BATCH_SIZE = 10
INTERVAL = .5
LEASE_SECONDS = 180
# Leave time for a connect/read timeout and protect the second-resolution
# GitHub clock across hosts. Ordinary handoff occurs by CAS as soon as done.
SEND_MARGIN = 80
CLOCK_MARGIN = 2
ENDPOINTS = frozenset(('/api/corpCode.xml', '/api/fnlttMultiAcnt.json', '/api/list.json',
                       '/api/fnlttSinglAcntAll.json', '/api/fnlttXbrl.xml', '/api/xbrlTaxonomy.json'))


class QuotaDeferred(RuntimeError):
    pass


def instant(value):
    value = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError('Aware OpenDART quota clock required')
    return value.astimezone(timezone.utc)


def new_state(account, now):
    return dict(version=VERSION, account=account, created_at=instant(now).isoformat(), buckets={},
                reservations={}, blocked_until=None, revision=0, lease=None)


def _bucket(clock):
    return (instant(clock).replace(second=0, microsecond=0) + timedelta(minutes=1)).isoformat()


def _upgrade(state, now):
    if state.get('version') == 'opendart-account-budget-v1':
        state['buckets'] = {}
        for clock in state['reservations'].values():
            end = _bucket(clock)
            state['buckets'][end] = state['buckets'].get(end, 0) + 1
        state['reservations'] = dict(sorted(state['reservations'].items(), key=lambda x: (x[1], x[0]))[-256:])
        state['version'] = V2
    if state.get('version') == V2:
        # Drain recent legacy sends before installing the exclusive protocol.
        # Legacy readers reject v3 and therefore cannot admit any new sends.
        last_slot = instant(state.pop('next_slot'))
        if state['reservations'] and now < last_slot + timedelta(seconds=SEND_MARGIN + CLOCK_MARGIN):
            raise QuotaDeferred('OpenDART legacy reservation drain')
        state.update(version=VERSION, lease=None)
    return state


def validate(state, account):
    if not re.fullmatch('[0-9a-f]{64}', account) or state.get('account') != account:
        raise ValueError('OpenDART quota account binding mismatch')
    if (set(state) != set(new_state(account, datetime.now(timezone.utc))) or state['version'] != VERSION
            or type(state['revision']) is not int or state['revision'] < 0
            or not isinstance(state['reservations'], dict) or len(state['reservations']) > 256
            or not isinstance(state['buckets'], dict) or len(state['buckets']) > 1444):
        raise ValueError('Invalid OpenDART quota state')
    instant(state['created_at'])
    if state['blocked_until'] is not None:
        instant(state['blocked_until'])
    for rid, clock in state['reservations'].items():
        if str(uuid.UUID(rid)) != rid:
            raise ValueError('Invalid reservation identity')
        instant(clock)
    for clock, count in state['buckets'].items():
        instant(clock)
        if type(count) is not int or not 1 <= count <= MAX_COUNT:
            raise ValueError('Invalid quota bucket')
    lease = state['lease']
    if lease is not None:
        if not isinstance(lease, dict) or set(lease) != {'id', 'expires_at'} or lease['id'] not in state['reservations']:
            raise ValueError('Invalid OpenDART batch lease')
        if instant(lease['expires_at']) != instant(state['reservations'][lease['id']]) + timedelta(seconds=LEASE_SECONDS):
            raise ValueError('Invalid OpenDART batch expiry')


def _read(account, token, key):
    started = time.monotonic()
    try:
        remote, date = _api('GET', PATH, token=token, revalidate=True, include_date=True)
    except RuntimeError as exc:
        if 'HTTP 404' not in str(exc):
            raise
        started = time.monotonic()
        history, date = _api('GET', '/commits?path=.github%2Fopendart-quota.json&per_page=1',
                             token=token, revalidate=True, include_date=True)
        if not isinstance(history, list) or history:
            raise ValueError('Missing established OpenDART quota journal')
        clock = _server_clock(date)
        return None, new_state(account, clock), clock, started
    clock = _server_clock(date)
    content = remote.get('content')
    if not isinstance(content, str) or len(content) > 3 * 1024**2:
        raise ValueError('Invalid bounded quota journal')
    state = _upgrade(verify_control(_loads(base64.b64decode(content)), key), clock)
    validate(state, account)
    return remote, state, clock, started


def _server_clock(date):
    if not isinstance(date, str):
        raise ValueError('GitHub clock unavailable for OpenDART quota')
    return instant(parsedate_to_datetime(date))


def _write(remote, state, token, key):
    payload = dict(message='Update bounded OpenDART account budget', branch='main',
                   content=base64.b64encode(_canonical(sign_control(state, key))).decode())
    if remote:
        payload['sha'] = remote['sha']
    response = _api('PUT', PATH, token=token, payload=payload)
    commit = response.get('commit', {}).get('sha')
    if not isinstance(commit, str) or not re.fullmatch('[0-9a-f]{40}', commit):
        raise RuntimeError('OpenDART reservation commit unconfirmed')
    confirmed = _api('GET', PATH + '?ref=' + commit, token=token, revalidate=True)
    observed = verify_control(_loads(base64.b64decode(confirmed['content'])), key)
    if observed != state:
        raise ValueError('OpenDART reservation readback mismatch')


def _check_cooldown(state, clock):
    if state['blocked_until'] and instant(state['blocked_until']) > clock:
        raise QuotaDeferred('OpenDART shared provider cooldown')


@dataclass
class Batch:
    id: str
    remaining: int
    send_before: float


def _acquire(account, token, key, count):
    rid = str(uuid.uuid4())
    for attempt in range(8):
        remote, state, clock, started = _read(account, token, key)
        _check_cooldown(state, clock)
        lease = state['lease']
        if rid in state['reservations']:
            if not lease or lease['id'] != rid:
                raise QuotaDeferred('OpenDART batch retry is no longer active')
            expiry = instant(lease['expires_at'])
            return Batch(rid, count, started + (expiry - clock).total_seconds() - SEND_MARGIN)
        if lease and instant(lease['expires_at']) + timedelta(seconds=CLOCK_MARGIN) > clock:
            raise QuotaDeferred('OpenDART account batch is held by another collector')
        if clock < instant(state['created_at']):
            raise ValueError('OpenDART quota clock regression')
        cutoff = clock - timedelta(days=1)
        state['buckets'] = {k: v for k, v in state['buckets'].items() if instant(k) > cutoff}
        bucket = _bucket(clock)
        if state['buckets'].get(bucket, 0) > MAX_COUNT - count:
            raise ValueError('OpenDART usage counter overflow')
        state['buckets'][bucket] = state['buckets'].get(bucket, 0) + count
        kept = sorted((r for r in state['reservations'].items() if instant(r[1]) > cutoff),
                      key=lambda r: (r[1], r[0]))[-255:]
        state['reservations'] = dict(kept)
        state['reservations'][rid] = clock.isoformat()
        expiry = clock + timedelta(seconds=LEASE_SECONDS)
        state['lease'] = dict(id=rid, expires_at=expiry.isoformat())
        state['revision'] += 1
        try:
            _write(remote, state, token, key)
        except RuntimeError:
            if attempt == 7:
                raise
            time.sleep(.1 * (attempt + 1))
            continue
        return Batch(rid, count, started + LEASE_SECONDS - SEND_MARGIN)


def _finish(account, token, key, rid, cooldown=None):
    until = None
    for attempt in range(8):
        remote, state, clock, _ = _read(account, token, key)
        if cooldown is not None and until is None:
            value, default = cooldown
            # Round relative delays up because the Date header is in whole seconds.
            until = _retry_until(value, default_seconds=default, now=clock + timedelta(seconds=1))
        changed = False
        if until is not None and (not state['blocked_until'] or instant(state['blocked_until']) < until):
            state['blocked_until'] = until.isoformat()
            changed = True
        if state['lease'] and state['lease']['id'] == rid:
            state['lease'] = None
            changed = True
        if not changed:
            return
        state['revision'] += 1
        try:
            _write(remote, state, token, key)
            return
        except RuntimeError:
            if attempt == 7:
                raise
            time.sleep(.1 * (attempt + 1))


class OpenDartHTTP:
    def __init__(self, *, api_key=None, token=None, key=None, batch_size=BATCH_SIZE):
        self._secret = api_key or os.environ.get('OPENDART_API_KEY')
        self._token = token or os.environ.get('GITHUB_TOKEN')
        self._key = key or os.environ.get('PRICE_DATA_KEY')
        if not all((self._secret, self._token, self._key)):
            raise ValueError('Shared OpenDART credential/quota authentication unavailable')
        if type(batch_size) is not int or not 1 <= batch_size <= BATCH_SIZE:
            raise ValueError('Bounded OpenDART batch size required')
        self._account = hashlib.sha256(('price-lab:opendart:' + self._secret).encode()).hexdigest()
        self._batch_size = batch_size
        self._batch = None
        self._next_send = 0
        self._unconfirmed_cooldown = None
        self._lock = Lock()

    def _release(self, cooldown=None):
        batch, self._batch = self._batch, None
        if batch is not None:
            if cooldown is not None:
                self._unconfirmed_cooldown = (batch.id, cooldown)
                self._publish_cooldown()
            else:
                _finish(self._account, self._token, self._key, batch.id)

    def _publish_cooldown(self):
        rid, cooldown = self._unconfirmed_cooldown
        _finish(self._account, self._token, self._key, rid, cooldown)
        self._unconfirmed_cooldown = None

    def close(self):
        with self._lock:
            try:
                if self._unconfirmed_cooldown is not None:
                    self._publish_cooldown()
                self._release()
            except (ValueError, RuntimeError, OSError):
                LOG.warning('OpenDART batch close could not be confirmed by GitHub')

    def get(self, endpoint, params):
        if endpoint not in ENDPOINTS or not isinstance(params, dict) or 'crtfc_key' in params:
            raise ValueError('Registered OpenDART endpoint and secret-free parameters required')
        with self._lock:
            if self._unconfirmed_cooldown is not None:
                self._publish_cooldown()
            if self._batch is not None and (not self._batch.remaining or time.monotonic() >= self._batch.send_before):
                self._release()
            if self._batch is None:
                try:
                    self._batch = _acquire(self._account, self._token, self._key, self._batch_size)
                except QuotaDeferred:
                    raise
                except (ValueError, RuntimeError, OSError) as exc:
                    LOG.warning('OpenDART batch acquisition failed (%s)', type(exc).__name__)
                    raise
                # Confirmation follows the previous owner's release or expiry.
                self._next_send = time.monotonic() + INTERVAL
            delay = self._next_send - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            try:
                _, state, clock, _ = _read(self._account, self._token, self._key)
            except QuotaDeferred:
                raise
            except (ValueError, RuntimeError, OSError) as exc:
                LOG.warning('OpenDART shared journal preflight failed (%s)', type(exc).__name__)
                raise
            _check_cooldown(state, clock)
            if (not state['lease'] or state['lease']['id'] != self._batch.id
                    or time.monotonic() >= self._batch.send_before):
                self._release()
                raise QuotaDeferred('OpenDART batch expired before dispatch')
            # Consume before calling the provider. A lost response spends this permit.
            self._batch.remaining -= 1
            try:
                return self._fetch(endpoint, params)
            finally:
                self._next_send = time.monotonic() + INTERVAL

    def _fetch(self, endpoint, params):
        try:
            with requests.get('https://opendart.fss.or.kr' + endpoint,
                              params={**params, 'crtfc_key': self._secret}, timeout=(15, 60),
                              allow_redirects=False, stream=True) as response:
                retry_after = response.headers.get('Retry-After')
                if response.status_code == 429:
                    self._release((retry_after, 60))
                    raise QuotaDeferred('OpenDART HTTP 429 shared cooldown')
                if response.status_code != 200:
                    LOG.warning('OpenDART provider %s returned HTTP %d', endpoint, response.status_code)
                    raise RuntimeError('OpenDART HTTP status ' + str(response.status_code))
                pieces = []
                size = 0
                for chunk in response.iter_content(1024 * 1024):
                    size += len(chunk)
                    if size > 64 * 1024**2:
                        LOG.warning('OpenDART provider %s exceeded the 64MiB response limit', endpoint)
                        raise ValueError('OpenDART response exceeds 64MiB')
                    pieces.append(chunk)
                body = b''.join(pieces)
        except requests.RequestException as exc:
            LOG.warning('OpenDART provider %s transport failed (%s)', endpoint, type(exc).__name__)
            raise RuntimeError('OpenDART transport failed; reservation retained') from None

        captured = datetime.now(timezone.utc)
        if body.lstrip().startswith(b'{'):
            try:
                limited = json.loads(body).get('status') == '020'
            except (ValueError, AttributeError):
                limited = False
        else:
            limited = body.lstrip().startswith(b'<') and re.search(br'<status>\s*020\s*</status>', body)
        if limited:
            self._release((retry_after, 3600))
            raise QuotaDeferred('OpenDART status 020 shared cooldown')
        return body, captured


def _retry_until(value, *, default_seconds, now=None):
    now = now or datetime.now(timezone.utc)
    if value:
        try:
            if re.fullmatch('[0-9]+', str(value)):
                return now + timedelta(seconds=int(value))
            return max(now, instant(parsedate_to_datetime(value)))
        except (ValueError, TypeError, OverflowError):
            pass
    return now + timedelta(seconds=default_seconds)
