"""Immutable encrypted research packages. Full database transport is never used.

The cloud producer calls only discovery, load_package and publish_package.
Local synchronization imports the database applier inside pull_latest only.
"""
import hashlib
from collections import deque
from itertools import chain
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import os
from pathlib import Path
import re
import tempfile
from urllib.parse import urlsplit

import requests
from .daily_delta_transport import (
    PackageAPIHTTPError, PackageAPITransportError, PackageDownloadHTTPError, _IncompleteDiscovery,
    _confirm_catalog, _package_tag, _package_metadata, _list_catalog, _newest_catalog,
    _download_package, _publish_package, _release_page,
)

REPOSITORY='do0405/price-lab-data'
API='https://api.github.com/repos/'+REPOSITORY
PURPOSE='kr-research-delta'
ASSET='research.pldelta'
MAX_ASSET_BYTES=129*1024**2
MAX_RECEIVE_PACKAGES=1000
MAX_PAGES=100
MAX_TAG_LOOKUPS=4000
_HEX=re.compile(r'[0-9a-f]{64}')
UNSET=object()
_DISCOVERY_ATTEMPTS=3




def _confirmed_discovery(discover,*,confirm_empty=False):
    return _confirm_catalog(discover,kind='research',attempts=_DISCOVERY_ATTEMPTS,confirm_empty=confirm_empty)


def package_tag(sequence,digest):
    return _package_tag(sequence,digest,kind='research')


class ResearchAPIHTTPError(PackageAPIHTTPError):
    def __init__(self, status_code):
        super().__init__(status_code, kind='Research')


def _api(method,path,*,token=None,payload=None,stream=None):
    url=path if path.startswith('https://') else API+path
    if urlsplit(url).hostname not in ('api.github.com','uploads.github.com'):
        raise ValueError('Invalid research package API host')
    headers={'Accept':'application/vnd.github+json','X-GitHub-Api-Version':'2022-11-28'}
    if method=='GET' and path.startswith('/releases?'):headers['Cache-Control']='no-cache'
    token=token or os.environ.get('GITHUB_TOKEN')
    if token:headers['Authorization']='Bearer '+token
    if stream is not None:headers['Content-Type']='application/octet-stream'
    try:
        response=requests.request(method,url,headers=headers,
            json=payload if stream is None else None,data=stream,
            timeout=(20,180),allow_redirects=False)
    except requests.RequestException:
        raise PackageAPITransportError('Research package API transport failed') from None
    if response.status_code not in (200,201,204):
        raise ResearchAPIHTTPError(response.status_code)
    try:return response.json() if response.content else {}
    except (ValueError,TypeError):raise ValueError('Invalid research package API response') from None


def package_metadata(release):
    return _package_metadata(release,kind='research',purpose=PURPOSE,stream_id='kr-reference-evidence-v1',
                             asset_name=ASSET,max_asset_bytes=MAX_ASSET_BYTES,repository=REPOSITORY,tag=package_tag)


def list_packages(*,after_sequence=0,expected_cursor_hash=None,max_pages=MAX_PAGES,token=None):
    return _confirmed_discovery(lambda:_list_packages(after_sequence=after_sequence,
        expected_cursor_hash=expected_cursor_hash,max_pages=max_pages,token=token),
        confirm_empty=not after_sequence)


def _list_packages(*,after_sequence,expected_cursor_hash,max_pages,token):
    return _list_catalog(kind='research',api=_api,metadata=package_metadata,after_sequence=after_sequence,
                         expected_cursor_hash=expected_cursor_hash,max_pages=max_pages,max_pages_limit=MAX_PAGES,token=token)


def newest_package(*,token=None):
    return _confirmed_discovery(lambda:_newest_package(token=token),confirm_empty=True)


def _newest_package(*,token):
    return _newest_catalog(kind='research',api=_api,metadata=package_metadata,max_pages=MAX_PAGES,token=token)


def _canonical_head(head):
    if head is None:return None
    if not isinstance(head,dict) or set(head)!={'sequence','package_sha256'}:
        raise ValueError('Invalid canonical research head')
    if type(head['sequence']) is not int or not 1<=head['sequence']<2**63:
        raise ValueError('Invalid canonical research head sequence')
    package_tag(head['sequence'],head['package_sha256'])
    return head


def canonical_newest(head,*,token=None):
    """Resolve the committed exact identity; a newer ready release is irrelevant."""
    head=_canonical_head(head)
    if head is None:return None
    tag=package_tag(head['sequence'],head['package_sha256'])
    try:release=_api('GET','/releases/tags/'+tag,token=token)
    except RuntimeError as exc:
        if 'HTTP 404' not in str(exc):raise
        raise ValueError('Canonical research head is missing') from None
    meta=package_metadata(release)
    if (meta['sequence'],meta['package_sha256'])!=(head['sequence'],head['package_sha256']):
        raise ValueError('Canonical research head identity mismatch')
    return release


def canonical_packages(head,*,after_sequence=0,expected_cursor_hash=None,token=None):
    """Walk exact digest ancestry in bounded listings, ignoring orphan branches."""
    return _confirmed_discovery(lambda:_canonical_packages(head,after_sequence=after_sequence,
        expected_cursor_hash=expected_cursor_hash,token=token))


def _canonical_packages(head,*,after_sequence,expected_cursor_hash,token):
    head=_canonical_head(head)
    if type(after_sequence) is not int or not 0<=after_sequence<2**63:
        raise ValueError('Invalid canonical research cursor')
    if after_sequence and (not isinstance(expected_cursor_hash,str) or not _HEX.fullmatch(expected_cursor_hash)):
        raise ValueError('Applied research cursor hash is required')
    if head is None:
        if after_sequence:raise ValueError('Canonical research package rollback detected')
        return []
    if after_sequence>head['sequence']:
        raise ValueError('Canonical research package rollback detected')
    found={};selected=[];sequence=head['sequence'];digest=head['package_sha256'];listed=False;lookups=0
    for page in range(1,MAX_PAGES+1):
        rows=_release_page(_api,page,token=token)
        capped=rows is None
        if capped:rows=[]
        if not isinstance(rows,list) or len(rows)>100:raise ValueError('Invalid research package listing')
        listed=listed or bool(rows)
        for release in rows:
            if not isinstance(release,dict):raise ValueError('Invalid research package listing')
            if not str(release.get('tag_name','')).startswith('delta-research-'):continue
            if release.get('draft') or release.get('prerelease'):continue
            meta=package_metadata(release);identity=(meta['sequence'],meta['package_sha256'])
            if identity in found and package_metadata(found[identity])!=meta:
                raise ValueError('Conflicting canonical research package metadata')
            found[identity]=release
        while capped or (sequence,digest) in found:
            if (sequence,digest) not in found:
                # Each predecessor digest names its exact tag, so the walk
                # needs no listing beyond GitHub's 1000-release cap.
                if lookups>=MAX_TAG_LOOKUPS:raise ValueError('Canonical research package discovery bound reached')
                lookups+=1
                found[(sequence,digest)]=canonical_newest(dict(sequence=sequence,package_sha256=digest),token=token)
            release=found[(sequence,digest)];meta=package_metadata(release)
            if sequence==after_sequence:
                if digest!=expected_cursor_hash:
                    raise ValueError('Canonical research cursor mismatch')
                return list(reversed(selected))
            selected.append(release)
            if sequence==1:
                if after_sequence:raise ValueError('Canonical research cursor is missing')
                return list(reversed(selected))
            sequence-=1;digest=meta['previous_package_sha256']
            if sequence==after_sequence and digest!=expected_cursor_hash:
                raise ValueError('Canonical research cursor mismatch')
        if len(rows)<100:
            raise _IncompleteDiscovery('Canonical research head or ancestor is missing; sequence gap',empty_catalog=not listed)
    raise ValueError('Canonical research package discovery bound reached')


def download_package(release,directory,*,asset_api=False):
    return _download_package(release,directory,kind='research',metadata=package_metadata,asset_name=ASSET,asset_api=asset_api)


def load_package(release,work_root,*,key=None,asset_api=False):
    from .research_delta_codec import open_package_with_identity
    meta=package_metadata(release)
    Path(work_root).mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='research-read-',dir=work_root) as temporary:
        payload,identity=open_package_with_identity(download_package(release,temporary,asset_api=asset_api),
            key=key or os.environ.get('PRICE_DATA_KEY'))
    if any(identity.get(k)!=meta.get(k) for k in ('package_sha256','sequence','stream_id','previous_package_sha256')):
        raise ValueError('Authenticated research package metadata mismatch')
    return payload


def ordered_packages(releases,work_root,*,key=None,asset_api=False):
    """Two local read-ahead jobs; only the caller applies in canonical order.

    Each existing loader authenticates and owns its temporary directory. Closing
    the iterator cancels queued jobs and joins running readers before returning.
    Selection/byte limits remain the caller's responsibility; no DB work runs in
    these threads. Including the applier's retained first and current values,
    at most four payload generations can coexist during handoff. The existing
    128MiB JSON-byte limit is not a bound on decoded Python objects or RSS.
    """
    iterator=iter(releases);pending=deque();end=object()
    options={'asset_api':True} if asset_api else {}
    with ThreadPoolExecutor(max_workers=2,thread_name_prefix='research-read') as pool:
        try:
            for _ in range(2):
                release=next(iterator,end)
                if release is end:break
                pending.append(pool.submit(load_package,release,work_root,key=key,**options))
            while pending:
                future=pending.popleft()
                yield future.result()
                release=next(iterator,end)
                if release is not end:
                    pending.append(pool.submit(load_package,release,work_root,key=key,**options))
        finally:
            for future in pending:future.cancel()


def _prepared_ciphertext(path,release):
    meta=package_metadata(release);path=Path(path)
    if path.is_symlink() or path.is_junction() or not path.is_file():
        raise ValueError('Unsafe or missing prepared research package')
    if path.stat().st_size!=release['assets'][0]['size']:
        raise ValueError('Prepared research package size mismatch')
    digest=hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda:stream.read(1024*1024),b''):digest.update(block)
    if digest.hexdigest()!=meta['ciphertext_sha256']:
        raise ValueError('Prepared research package ciphertext mismatch')
    return meta


def _read_prepared(path,release,key):
    from .research_delta_codec import open_package_with_identity
    meta=_prepared_ciphertext(path,release)
    value,identity=open_package_with_identity(path,key=key or os.environ.get('PRICE_DATA_KEY'))
    if any(identity.get(k)!=meta.get(k) for k in ('package_sha256','sequence','stream_id','previous_package_sha256')):
        raise ValueError('Authenticated prepared research package mismatch')
    return value


def prepare_packages(releases,work_root,*,key=None,asset_api=False):
    """Finish all network/authentication before taking the canonical writer.

    Only authenticated ciphertext is retained by immutable content identity.
    An interrupted suffix reuses its closed prefix; decoded objects are not
    accumulated. The caller already bounds count/bytes and owns transport lock.
    """
    if not 1<=len(releases)<=1000:raise ValueError('Bounded prepared research suffix required')
    root=Path(work_root)
    if root.is_symlink() or root.is_junction():raise ValueError('Unsafe prepared research root')
    root.mkdir(parents=True,exist_ok=True)
    cache=root/'closed'
    if cache.is_symlink() or cache.is_junction():raise ValueError('Unsafe prepared research folder')
    cache.mkdir(exist_ok=True)
    def prepare(release):
        meta=package_metadata(release);target=cache/(meta['ciphertext_sha256']+'.pldelta')
        if target.exists() or target.is_symlink():
            _read_prepared(target,release,key)
        else:
            with tempfile.TemporaryDirectory(prefix='research-stage-',dir=root) as temporary:
                path=download_package(release,temporary,asset_api=asset_api)
                _read_prepared(path,release,key)
                with path.open('r+b') as stream:stream.flush();os.fsync(stream.fileno())
                os.replace(path,target)
        return release,target
    with ThreadPoolExecutor(max_workers=2,thread_name_prefix='research-stage') as pool:
        return list(pool.map(prepare,releases))


def read_prepared_packages(prepared,*,key=None):
    """Bounded local decoding only; never downloads during a DB transaction."""
    for release,path in prepared:yield _read_prepared(path,release,key)


def remove_prepared_packages(prepared):
    """Caller proved this selected suffix committed; keep altered/unknown files."""
    for release,path in prepared:
        meta=_prepared_ciphertext(path,release)
        if path.name!=meta['ciphertext_sha256']+'.pldelta' or path.parent.name!='closed':
            raise ValueError('Prepared package cleanup ownership mismatch')
        if any(p.is_symlink() or p.is_junction() for p in (path.parent,path.parent.parent)):
            raise ValueError('Unsafe prepared package cleanup')
    removed=0
    for path in dict.fromkeys(path for _,path in prepared):
        removed+=path.stat().st_size;path.unlink()
    return removed


def publish_package(payload,*,key=None,token=None,work_root=None,expected_head=UNSET):
    from .research_delta_codec import package_digest,seal_package
    digest=package_digest(payload)
    if expected_head is not UNSET:
        head=_canonical_head(expected_head)
        if (payload['sequence']!=(head['sequence']+1 if head else 1) or
                payload.get('previous_package_sha256')!=(head['package_sha256'] if head else None)):
            raise ValueError('Research package does not extend the canonical head')
    def parent():
        if expected_head is not UNSET:return head
        latest=newest_package(token=token)
        return package_metadata(latest) if latest else None
    return _publish_package(payload,kind='research',purpose=PURPOSE,stream_id='kr-reference-evidence-v1',
        asset_name=ASSET,digest=digest,seal=seal_package,tag=package_tag,api=_api,metadata=package_metadata,
        parent=parent,make_latest='false',key=key,token=token,work_root=work_root)


def pull_latest(root,*,key=None,max_packages=1,max_bytes=None,token=None,progress=None,before_apply=None):
    """Local only: bounded, contiguous research suffix; failures retain cursor."""
    import duckdb
    from .ingestion import managed_lock,current_reader
    from .research_delta_apply import apply_packages
    from .research_ownership import read_control
    if type(max_packages) is not int or not 1<=max_packages<=MAX_RECEIVE_PACKAGES:raise ValueError('Invalid research apply bound')
    if max_bytes is not None and (type(max_bytes) is not int or max_bytes<1):raise ValueError('Invalid research byte bound')
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    with managed_lock(root/'research-transport'):
        after=0;cursor_hash=None
        with current_reader(root) as current:
            if current is None:raise ValueError('Preserved local baseline required')
            with duckdb.connect(current['resolved_path'],read_only=True) as db:
                if 'research_delta_receipts' in {r[0] for r in db.execute('SHOW TABLES').fetchall()}:
                    row=db.execute("SELECT sequence,package_sha256 FROM research_delta_receipts WHERE stream_id='kr-reference-evidence-v1' ORDER BY sequence DESC LIMIT 1").fetchone()
                    if row:after,cursor_hash=row
            manifest=dict(current)
        remote_head_sequence=None
        def discover(sequence,digest):
            nonlocal remote_head_sequence
            control=read_control(token=token,key=key)
            if control is not None:
                remote_head_sequence=control['head']['sequence'] if control.get('head') else 0
            options=dict(after_sequence=sequence,expected_cursor_hash=digest,token=token)
            return canonical_packages(control['head'],**options) if control else list_packages(**options)
        releases=discover(after,cursor_hash)
        selected=[];size=0
        for release in releases[:max_packages]:
            amount=release['assets'][0]['size']
            if max_bytes is not None and size+amount>max_bytes:
                if not selected:raise ValueError('First pending package exceeds receive byte budget')
                break
            selected.append(release);size+=amount
        if selected:
            if progress:progress('DOWNLOADING')
            prepared=prepare_packages(selected,root/'research-download',key=key,asset_api=True)
            if before_apply is not None:
                if progress:progress('WAITING_PRICE_PUBLICATION')
                before_apply()
            with closing(read_prepared_packages(prepared,key=key)) as payloads:
                first=next(payloads)
                suffix=chain((first,),payloads)
                del first
                if progress:progress('WAITING_WRITER')
                result=apply_packages(suffix,root,**({'on_progress':progress} if progress else {}))
            if result.get('error_code')=='RESEARCH_STORAGE_RESERVE_REQUIRED':
                return {**result,'more_available':False,'downloaded':True,
                    'transport':'research-delta-v1','ciphertext_bytes':size,'cloud_database':False}
            if result['status'] not in ('PUBLISHED','UNCHANGED','COMMITTED_RECOVERY_PENDING'):
                if result.get('failure_http_status') is not None:
                    raise PackageDownloadHTTPError(result['failure_http_status'])
                if result.get('failure_reason')=='REMOTE_TRANSPORT_UNAVAILABLE':
                    raise requests.ConnectionError('Research transport interrupted; previous cursor retained')
                if result.get('failure_type')=='TimeoutError':
                    if result.get('failure_reason')=='CANONICAL_READER_BUSY':
                        raise TimeoutError('Canonical publication reader drain timed out')
                    if result.get('failure_reason')=='LOCAL_WRITER_BUSY':
                        raise TimeoutError('Managed dataset lock timed out')
                    raise TimeoutError('Research apply timed out; previous cursor retained')
                if result.get('failure_type')=='PermissionError':
                    raise PermissionError('Research apply temporarily blocked; previous cursor retained')
                raise ValueError('Research validation failed; previous cursor retained')
            if result.get('applied_sequence',0)>=package_metadata(selected[-1])['sequence']:
                try:remove_prepared_packages(prepared)
                except (OSError,ValueError):result['warning_code']='RESEARCH_STAGED_CLEANUP_DEFERRED'
        else:result={'status':'UNCHANGED','applied_packages':[],'manifest':manifest}
        remaining_packages=len(releases)-len(selected)
        more=remaining_packages>0
        if selected and not more:
            # A multi-GB local publication can overlap new ready cloud batches.
            # Rediscovery is reporting after the committed cursor, not a second
            # application or a reason to roll back an already valid publication.
            try:
                pending=discover(result['applied_sequence'],result['package_sha256'])
                remaining_packages=len(pending);more=bool(pending)
            except Exception:
                result['warning_code']='RESEARCH_TIP_CHECK_UNAVAILABLE'
                remaining_packages=None  # Committed prefix, frontier not confirmed.
        return {**result,'status':'MORE_AVAILABLE' if more and result['status']!='COMMITTED_RECOVERY_PENDING' else result['status'],
            'more_available':more,'downloaded':bool(selected),'transport':'research-delta-v1',
            'ciphertext_bytes':size,'cloud_database':False,'remote_head_sequence':remote_head_sequence,
            'remaining_packages':remaining_packages}


