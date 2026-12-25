"""Immutable encrypted daily packages. Full database transport is never used.

The cloud producer calls only discovery, load_package and publish_package.
Local synchronization imports the database applier inside pull_latest only.
"""
import hashlib
import base64
from itertools import chain
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import re
import tempfile
import time
from urllib.parse import urlsplit

import requests

REPOSITORY='do0405/price-lab-data'
API='https://api.github.com/repos/'+REPOSITORY
PURPOSE='price-daily-delta'
ASSET='daily.pldelta'
MAX_ASSET_BYTES=513*1024**2
MAX_PAGES=100
MAX_TAG_LOOKUPS=4000
_HEX=re.compile(r'[0-9a-f]{64}')
_DISCOVERY_ATTEMPTS=3
TRANSIENT_DOWNLOAD_HTTP_STATUSES=(408,500,502,503,504)


class PackageDownloadHTTPError(RuntimeError):
    def __init__(self, status_code):
        super().__init__('Package download HTTP failure')
        self.status_code = status_code


class PackageAPIHTTPError(RuntimeError):
    def __init__(self, status_code, *, kind='Daily'):
        self.status_code = status_code
        super().__init__(f'{kind} package API failed: HTTP {status_code}')


class PackageAPITransportError(RuntimeError):
    """No response arrived, so the request may or may not have been applied."""


class _IncompleteDiscovery(ValueError):
    def __init__(self,message,*,empty_catalog=False):
        super().__init__(message)
        self.empty_catalog=empty_catalog


def _confirm_catalog(discover, *, kind, attempts, confirm_empty=False):
    # A successful HTTP response can be a transient incomplete listing. Each
    # confirmation starts over; never assemble a log from different snapshots.
    all_empty=True;last_incomplete=None
    for attempt in range(attempts):
        try:result=discover()
        except _IncompleteDiscovery as exc:
            all_empty=all_empty and exc.empty_catalog
            if not exc.empty_catalog:last_incomplete=exc
            if attempt==attempts-1:
                message=f'{kind.capitalize()} package catalog unavailable after repeated empty listings' if all_empty else str(last_incomplete or exc)
                raise ValueError(message) from None
        else:
            if result:return result
            # Empty follow-up responses cannot erase an already observed gap.
            if last_incomplete is not None:
                if attempt==attempts-1:raise ValueError(str(last_incomplete)) from None
            elif not confirm_empty or attempt==attempts-1:return result


def _package_tag(sequence, digest, *, kind):
    if type(sequence) is not int or sequence<1 or not isinstance(digest,str) or not _HEX.fullmatch(digest):
        raise ValueError(f'Invalid {kind} package identity')
    return f'delta-{kind}-{sequence:012d}-{digest}'


def _package_metadata(release, *, kind, purpose, stream_id, asset_name, max_asset_bytes, repository, tag):
    if not isinstance(release,dict) or release.get('draft') or release.get('prerelease'):
        raise ValueError(f'Only published {kind} packages are accepted')
    body=release.get('body')
    if not isinstance(body,str) or len(body.encode('utf-8'))>16000:
        raise ValueError(f'Invalid {kind} package description')
    try:meta=json.loads(body)
    except (ValueError,TypeError):raise ValueError(f'Invalid {kind} package description') from None
    if (not isinstance(meta,dict) or meta.get('purpose')!=purpose or
            meta.get('schema_version')!=1 or meta.get('ready') is not True or
            meta.get('stream_id')!=stream_id):
        raise ValueError(f'Invalid {kind} package purpose')
    sequence=meta.get('sequence');digest=meta.get('package_sha256')
    if release.get('tag_name')!=tag(sequence,digest):
        raise ValueError(f'{kind.capitalize()} package tag does not match content identity')
    previous=meta.get('previous_package_sha256')
    if ((sequence==1 and previous is not None) or
            (sequence>1 and (not isinstance(previous,str) or not _HEX.fullmatch(previous)))):
        raise ValueError(f'Invalid {kind} package predecessor')
    cipher=meta.get('ciphertext_sha256')
    if not isinstance(cipher,str) or not _HEX.fullmatch(cipher):
        raise ValueError(f'Invalid {kind} package ciphertext hash')
    assets=release.get('assets')
    if not isinstance(assets,list) or len(assets)!=1 or not isinstance(assets[0],dict):
        raise ValueError(f'{kind.capitalize()} package must contain one encrypted payload')
    asset=assets[0]
    if (asset.get('name')!=asset_name or type(asset.get('id')) is not int or asset['id']<1
            or type(asset.get('size')) is not int or not 0<asset['size']<=max_asset_bytes):
        raise ValueError(f'Invalid {kind} package asset')
    parsed=urlsplit(asset.get('browser_download_url',''))
    expected='/'+repository+'/releases/download/'+release['tag_name']+'/'+asset_name
    if (parsed.scheme!='https' or parsed.netloc!='github.com' or parsed.path!=expected
            or parsed.query or parsed.fragment):
        raise ValueError(f'Invalid {kind} package download URL')
    return meta


def _release_page(api,page,*,token):
    """One listing page, or None once GitHub's 1000-release listing cap is hit."""
    try:return api('GET',f'/releases?per_page=100&page={page}',token=token)
    except RuntimeError as exc:
        if page==1 or not str(exc).endswith('HTTP 422'):raise
        return None


def _tagged_identities(*,kind,api,token):
    """Digests by sequence. Tag references are complete and exist only once published."""
    rows=api('GET',f'/git/matching-refs/tags/delta-{kind}-',token=token)
    pattern=re.compile(rf'refs/tags/delta-{kind}-([0-9]{{12,19}})-([0-9a-f]{{64}})')
    found={}
    if not isinstance(rows,list):raise ValueError(f'Invalid {kind} package tag listing')
    for row in rows:
        match=pattern.fullmatch(row.get('ref','')) if isinstance(row,dict) else None
        if match is None:raise ValueError(f'Invalid {kind} package tag listing')
        found.setdefault(int(match[1]),set()).add(match[2])
    return found


def _tagged_release(sequence,digests,*,kind,api,metadata,token):
    if len(digests)!=1:raise ValueError(f'Conflicting {kind} packages at one sequence')
    digest=next(iter(digests));tag=_package_tag(sequence,digest,kind=kind)
    release=api('GET','/releases/tags/'+tag,token=token);meta=metadata(release)
    if (meta['sequence'],meta['package_sha256'])!=(sequence,digest):
        raise ValueError(f'{kind.capitalize()} package tag does not match content identity')
    return release,meta


def _list_tagged_catalog(*,kind,api,metadata,after_sequence,expected_cursor_hash,token):
    """The same contiguous suffix as a full listing, from one tag snapshot."""
    tagged=_tagged_identities(kind=kind,api=api,token=token);latest=max(tagged,default=0)
    if latest<after_sequence or not latest:raise _IncompleteDiscovery(f'Remote {kind} package rollback detected')
    if after_sequence and after_sequence not in tagged:raise _IncompleteDiscovery(f'Applied {kind} cursor is missing from the remote log')
    if after_sequence and tagged[after_sequence]!={expected_cursor_hash}:
        raise ValueError(f'Remote {kind} cursor conflicts with locally applied content')
    if latest-after_sequence>MAX_TAG_LOOKUPS:
        raise ValueError(f'{kind.capitalize()} package discovery bound reached; earlier pages required')
    releases=[];previous=expected_cursor_hash if after_sequence else None
    for sequence in range(after_sequence+1,latest+1):
        if sequence not in tagged:raise _IncompleteDiscovery(f'{kind.capitalize()} package sequence gap')
        release,meta=_tagged_release(sequence,tagged[sequence],kind=kind,api=api,metadata=metadata,token=token)
        if meta['previous_package_sha256']!=previous:raise ValueError(f'{kind.capitalize()} package predecessor mismatch')
        previous=meta['package_sha256'];releases.append(release)
    return releases


def _list_catalog(*, kind, api, metadata, after_sequence, expected_cursor_hash, max_pages, max_pages_limit, token):
    if type(after_sequence) is not int or after_sequence<0 or not 1<=max_pages<=max_pages_limit:
        raise ValueError(f'Invalid {kind} package discovery bounds')
    if after_sequence and (not isinstance(expected_cursor_hash,str) or not _HEX.fullmatch(expected_cursor_hash)):
        raise ValueError(f'Applied {kind} cursor hash is required')
    found={};seen_sequences={};reached_cursor=False;matched_cursor=False;latest_remote=0;listed=False
    for page in range(1,max_pages+1):
        rows=_release_page(api,page,token=token)
        if rows is None:
            return _list_tagged_catalog(kind=kind,api=api,metadata=metadata,after_sequence=after_sequence,
                                        expected_cursor_hash=expected_cursor_hash,token=token)
        if not isinstance(rows,list) or len(rows)>100:raise ValueError(f'Invalid {kind} package listing')
        listed=listed or bool(rows)
        for release in rows:
            if not isinstance(release,dict):raise ValueError(f'Invalid {kind} package listing')
            if not str(release.get('tag_name','')).startswith(f'delta-{kind}-'):continue
            # Incomplete uploads are not committed log entries.
            if release.get('draft') or release.get('prerelease'):continue
            meta=metadata(release);sequence=meta['sequence'];digest=meta['package_sha256']
            latest_remote=max(latest_remote,sequence)
            if sequence in seen_sequences and seen_sequences[sequence]!=digest:
                raise ValueError(f'Conflicting {kind} packages at one sequence')
            seen_sequences[sequence]=digest
            if sequence<=after_sequence:
                reached_cursor=True
                if sequence==after_sequence:
                    if digest!=expected_cursor_hash:raise ValueError(f'Remote {kind} cursor conflicts with locally applied content')
                    matched_cursor=True
            else:found[sequence]=(release,meta)
        if len(rows)<100 or reached_cursor:break
    else:
        raise ValueError(f'{kind.capitalize()} package discovery bound reached; earlier pages required')
    if after_sequence and latest_remote<after_sequence:
        raise _IncompleteDiscovery(f'Remote {kind} package rollback detected',empty_catalog=not listed)
    if after_sequence and not matched_cursor:raise _IncompleteDiscovery(f'Applied {kind} cursor is missing from the remote log')
    ordered=[found[k] for k in sorted(found)]
    expected=after_sequence+1
    previous=None
    for release,meta in ordered:
        if meta['sequence']!=expected:raise _IncompleteDiscovery(f'{kind.capitalize()} package sequence gap')
        if previous and meta['previous_package_sha256']!=previous:
            raise ValueError(f'{kind.capitalize()} package predecessor mismatch')
        previous=meta['package_sha256'];expected+=1
    return [release for release,_ in ordered]


def _newest_catalog(*, kind, api, metadata, max_pages, token):
    # A producer needs only the latest authenticated state, not the complete log.
    for page in range(1,max_pages+1):
        rows=_release_page(api,page,token=token)
        if rows is None:
            tagged=_tagged_identities(kind=kind,api=api,token=token)
            if not tagged:raise ValueError(f'Latest {kind} package discovery bound reached; refusing a new bootstrap')
            return _tagged_release(max(tagged),tagged[max(tagged)],kind=kind,api=api,metadata=metadata,token=token)[0]
        if not isinstance(rows,list) or len(rows)>100:raise ValueError(f'Invalid {kind} package listing')
        found=[]
        for release in rows:
            if not isinstance(release,dict):raise ValueError(f'Invalid {kind} package listing')
            if str(release.get('tag_name','')).startswith(f'delta-{kind}-') and not release.get('draft') and not release.get('prerelease'):
                meta=metadata(release)
                found.append((meta['sequence'],meta['package_sha256'],release))
        if found:
            top=max(n for n,_,_ in found);matches=[(digest,release) for n,digest,release in found if n==top]
            if len({digest for digest,_ in matches})!=1:
                raise ValueError(f'Conflicting latest {kind} package')
            return matches[0][1]
        if len(rows)<100:return None
    raise ValueError(f'Latest {kind} package discovery bound reached; refusing a new bootstrap')


def _download_package(release, directory, *, kind, metadata, asset_name, asset_api=False):
    meta=metadata(release);asset=release['assets'][0]
    directory=Path(directory);directory.mkdir(parents=True,exist_ok=True)
    target=directory/asset_name
    url,options,allowed_hosts=asset_download_request(asset,asset_api=asset_api)
    for attempt in range(3):
        digest=hashlib.sha256();total=0
        try:
            with requests.get(url,stream=True,
                    timeout=(20,120),allow_redirects=True,**options) as response:
                if response.status_code != 200:
                    raise PackageDownloadHTTPError(response.status_code)
                final=urlsplit(response.url)
                if final.scheme!='https' or final.hostname not in allowed_hosts:
                    raise ValueError(f'Invalid {kind} package redirect')
                with target.open('wb') as out:
                    for block in response.iter_content(1024*1024):
                        total+=len(block)
                        if total>asset['size']:raise ValueError(f'{kind.capitalize()} package exceeds declared size')
                        out.write(block);digest.update(block)
            if total!=asset['size']:raise ValueError(f'Incomplete {kind} package download')
            if digest.hexdigest()!=meta['ciphertext_sha256']:raise ValueError(f'{kind.capitalize()} package ciphertext hash mismatch')
            return target
        except requests.exceptions.SSLError:
            raise RuntimeError(f'{kind.capitalize()} package TLS verification failed') from None
        except PackageDownloadHTTPError as error:
            if attempt < 2 and 'api.github.com' in allowed_hosts and error.status_code in (403, 429):
                url,options,allowed_hosts=asset_download_request(asset,asset_api=False)
                continue
            if attempt==2 or error.status_code not in TRANSIENT_DOWNLOAD_HTTP_STATUSES:
                raise
            if 'api.github.com' in allowed_hosts and attempt==1:
                url,options,allowed_hosts=asset_download_request(asset,asset_api=False)
            time.sleep(attempt+1)
        except (requests.Timeout,requests.ConnectionError,requests.exceptions.ChunkedEncodingError):
            if attempt==2:raise requests.ConnectionError(f'{kind.capitalize()} package download exhausted retries') from None
            time.sleep(attempt+1)
    raise RuntimeError(f'{kind.capitalize()} package download failed')


def _confirmed_discovery(discover,*,confirm_empty=False):
    return _confirm_catalog(discover,kind='daily',attempts=_DISCOVERY_ATTEMPTS,confirm_empty=confirm_empty)


def package_tag(sequence,digest):
    return _package_tag(sequence,digest,kind='daily')


def _api(method,path,*,token=None,payload=None,stream=None,revalidate=False,include_date=False):
    url=path if path.startswith('https://') else API+path
    if urlsplit(url).hostname not in ('api.github.com','uploads.github.com'):
        raise ValueError('Invalid daily package API host')
    headers={'Accept':'application/vnd.github+json','X-GitHub-Api-Version':'2022-11-28'}
    if method=='GET' and (revalidate or path.startswith('/releases?')):headers['Cache-Control']='no-cache'
    token=token or os.environ.get('GITHUB_TOKEN')
    if token:headers['Authorization']='Bearer '+token
    if stream is not None:headers['Content-Type']='application/octet-stream'
    try:
        response=requests.request(method,url,headers=headers,
            json=payload if stream is None else None,data=stream,
            timeout=(20,180),allow_redirects=False)
    except requests.RequestException:
        raise PackageAPITransportError('Daily package API transport failed') from None
    if response.status_code not in (200,201,204):
        raise PackageAPIHTTPError(response.status_code)
    try:result=response.json() if response.content else {}
    except (ValueError,TypeError):raise ValueError('Invalid daily package API response') from None
    return (result,response.headers.get('Date')) if include_date else result


def package_metadata(release):
    return _package_metadata(release,kind='daily',purpose=PURPOSE,stream_id='price-daily-v1',
                             asset_name=ASSET,max_asset_bytes=MAX_ASSET_BYTES,repository=REPOSITORY,tag=package_tag)


def list_packages(*,after_sequence=0,expected_cursor_hash=None,max_pages=MAX_PAGES,token=None):
    return _confirmed_discovery(lambda:_list_packages(after_sequence=after_sequence,
        expected_cursor_hash=expected_cursor_hash,max_pages=max_pages,token=token),
        confirm_empty=not after_sequence)


def _list_packages(*,after_sequence,expected_cursor_hash,max_pages,token):
    return _list_catalog(kind='daily',api=_api,metadata=package_metadata,after_sequence=after_sequence,
                         expected_cursor_hash=expected_cursor_hash,max_pages=max_pages,max_pages_limit=MAX_PAGES,token=token)


def newest_package(*,token=None):
    return _confirmed_discovery(lambda:_newest_package(token=token),confirm_empty=True)


def _newest_package(*,token):
    return _newest_catalog(kind='daily',api=_api,metadata=package_metadata,max_pages=MAX_PAGES,token=token)


def asset_download_request(asset, *, asset_api):
    hosts=('github.com','release-assets.githubusercontent.com')
    if asset_api:
        return (f"{API}/releases/assets/{asset['id']}",
                {'headers':{'Accept':'application/octet-stream','Cache-Control':'no-cache'}},
                (*hosts,'api.github.com'))
    return asset['browser_download_url'],{},hosts


def download_package(release,directory,*,asset_api=False):
    return _download_package(release,directory,kind='daily',metadata=package_metadata,asset_name=ASSET,asset_api=asset_api)


def load_package(release,work_root,*,key=None,asset_api=False):
    Path(work_root).mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='daily-read-',dir=work_root) as temporary:
        return _open_download(release,download_package(release,temporary,asset_api=asset_api),key=key)


def _open_download(release,path,*,key):
    from .daily_delta_codec import open_package_with_identity
    meta=package_metadata(release)
    payload,identity=open_package_with_identity(path,key=key or os.environ.get('PRICE_DATA_KEY'))
    if any(identity.get(k)!=meta.get(k) for k in ('package_sha256','sequence','stream_id','previous_package_sha256')):
        raise ValueError('Authenticated daily package metadata mismatch')
    return payload


def _finalize_release(release, uploaded, body, *, kind, api, metadata, make_latest, token):
    """Publish an uploaded draft; confirm its state before repeating a lost request."""
    path = '/releases/' + str(release['id'])
    tag = release['tag_name']
    update = dict(tag_name=tag, name=tag, target_commitish='main',
                  body=json.dumps(body, separators=(',', ':')), draft=False, make_latest=make_latest)
    draft_body = json.dumps({**body, 'ready': False}, separators=(',', ':'))
    for delay in (2, 5, None):
        try:
            return api('PATCH', path, token=token, payload=update)
        except (PackageAPIHTTPError, PackageAPITransportError) as exc:
            if isinstance(exc, PackageAPIHTTPError) and exc.status_code not in (429, 500, 502, 503, 504):
                raise
            if delay is not None:
                time.sleep(delay)
            current = api('GET', path, token=token)
            assets = current.get('assets', [])
            if (current.get('id') != release['id'] or current.get('tag_name') != tag
                    or len(assets) != 1
                    or any(assets[0].get(field) != uploaded[field] for field in ('id', 'name', 'size'))):
                raise ValueError(f'{kind.capitalize()} release changed during finalization') from None
            if current.get('draft') is False and metadata(current) == body:
                return current
            if current.get('draft') is not True or current.get('body') != draft_body:
                raise ValueError(f'{kind.capitalize()} draft changed during finalization') from None
            if delay is None:
                raise


def _publish_package(payload,*,kind,purpose,stream_id,asset_name,digest,seal,tag,api,metadata,parent,make_latest,
                     key,token,work_root):
    """Upload one immutable package as a draft, then publish it."""
    label=kind.capitalize()
    tag=tag(payload['sequence'],digest)
    try:old=api('GET','/releases/tags/'+tag,token=token)
    except RuntimeError as exc:
        if 'HTTP 404' not in str(exc):raise
        old=None
    if old and not old.get('draft'):
        meta=metadata(old)
        if meta['package_sha256']!=digest:raise ValueError(f'Immutable {kind} package collision')
        return {'release_url':old['html_url'],'tag':tag,'unchanged':True,'sequence':payload['sequence'],'package_sha256':digest}
    head=parent()
    if (payload['sequence']!=(head['sequence']+1 if head else 1) or
            payload.get('previous_package_sha256')!=(head['package_sha256'] if head else None)):
        conflict=ValueError(f'{label} log advanced; collect again from the authenticated latest state')
        conflict.publication_conflict=dict(package_sequence=payload['sequence'],
            expected_parent_sequence=payload['sequence']-1,
            discovered_head_sequence=head['sequence'] if head else None,
            predecessor_matches=payload.get('previous_package_sha256')==(head['package_sha256'] if head else None))
        raise conflict
    Path(work_root or tempfile.gettempdir()).mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=kind+'-publish-',dir=work_root) as temporary:
        path=Path(temporary)/asset_name;sealed=seal(payload,path,key=key or os.environ.get('PRICE_DATA_KEY'))
        body=dict(purpose=purpose,schema_version=1,ready=False,stream_id=stream_id,
            sequence=payload['sequence'],package_sha256=digest,
            previous_package_sha256=payload.get('previous_package_sha256'),
            ciphertext_sha256=sealed['ciphertext_sha256'])
        if old:
            if old.get('tag_name')!=tag:raise ValueError(f'{label} draft identity mismatch')
            for asset in old.get('assets',[]):api('DELETE','/releases/assets/'+str(asset['id']),token=token)
            release=old
        else:
            release=api('POST','/releases',token=token,payload=dict(tag_name=tag,name=tag,
                target_commitish='main',draft=True,prerelease=False,body=json.dumps(body,separators=(',',':'))))
        if not release.get('draft') or release.get('tag_name')!=tag:raise ValueError(f'{label} draft identity mismatch')
        api('PATCH','/releases/'+str(release['id']),token=token,payload=dict(tag_name=tag,name=tag,
            target_commitish='main',body=json.dumps(body,separators=(',',':'))))
        with path.open('rb') as stream:
            uploaded=api('POST',release['upload_url'].split('{')[0]+'?name='+asset_name,token=token,stream=stream)
        if uploaded.get('name')!=asset_name or uploaded.get('size')!=path.stat().st_size:
            raise ValueError(f'{label} package upload receipt mismatch')
        body['ready']=True
        published=_finalize_release(release,uploaded,body,kind=kind,api=api,metadata=metadata,
            make_latest=make_latest,token=token)
        meta=metadata(published)
        if meta['package_sha256']!=digest:raise ValueError(f'Published {kind} package identity mismatch')
    return {'release_url':published['html_url'],'tag':tag,'unchanged':False,
        'sequence':payload['sequence'],'package_sha256':digest,'ciphertext_bytes':uploaded['size']}


def publish_package(payload,*,key=None,token=None,work_root=None):
    from .daily_delta_codec import package_digest,seal_package
    def parent():
        latest=newest_package(token=token)
        return package_metadata(latest) if latest else None
    return _publish_package(payload,kind='daily',purpose=PURPOSE,stream_id='price-daily-v1',asset_name=ASSET,
        digest=package_digest(payload),seal=seal_package,tag=package_tag,api=_api,metadata=package_metadata,
        parent=parent,make_latest='true',key=key,token=token,work_root=work_root)


def _retained_downloads(home, releases):
    """Reuse interrupted downloads only after matching the current release catalog.

    The caller still authenticates and checks plaintext identity and the receipt
    chain. Never consume or delete a previous receiver's workspace.
    """
    sizes = {}
    for release in releases:
        meta = package_metadata(release)
        sizes.setdefault(release['assets'][0]['size'], set()).add(meta['ciphertext_sha256'])
    found = {}
    def linked(p):
        return p.is_symlink() or p.is_junction()
    if linked(home):
        return found
    try:
        for folder in home.glob('daily-suffix-*'):
            if linked(folder) or not folder.is_dir():
                continue
            for part in folder.iterdir():
                if not part.name.isdecimal() or linked(part) or not part.is_dir():
                    continue
                path = part / ASSET
                try:
                    if linked(path) or not path.is_file():
                        continue
                    size = path.stat().st_size
                    if not sizes.get(size):
                        continue
                    with path.open('rb') as stream:
                        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
                    if digest in sizes[size]:
                        found[digest] = path
                        sizes[size].remove(digest)
                except OSError:
                    continue
    except OSError:
        pass  # A previous download may be inaccessible. Use the normal receiver.
    return found


def _retire_verified_downloads(root, receipts, key):
    """While holding daily-transport, recover only authenticated, committed scratch."""
    from .daily_delta_codec import open_package_with_identity
    from .replay_inputs import _safe_path, sha256_file
    from .storage_compression import _stamp
    from .housekeeping import _closed_file
    total = 0
    if not key or not receipts:
        return total
    try:
        home = _safe_path(Path(root)/'daily-download')
        for folder in home.glob('daily-suffix-*'):
            if not re.fullmatch(r'daily-suffix-[a-z0-9_]{8}',folder.name):
                continue
            try:
                parts = list(_safe_path(folder).iterdir())
            except (OSError, ValueError):
                continue
            for part in parts:
                if not re.fullmatch('[0-9]+',part.name):
                    continue
                try:
                    path = _safe_path(part/ASSET)
                    if (not path.is_file() or path.stat().st_nlink != 1 or not _closed_file(path)
                            or path.stat().st_size > MAX_ASSET_BYTES or list(part.iterdir()) != [path]):
                        continue
                    stamp, digest = _stamp(path), sha256_file(path)
                    identity = open_package_with_identity(path,key=key)[1]
                    sequence = identity['sequence']
                    if (identity['stream_id'] != 'price-daily-v1' or sequence not in receipts
                            or identity['package_sha256'] != receipts[sequence]
                            or identity['previous_package_sha256'] != receipts.get(sequence-1)):
                        continue
                    if (sha256_file(_safe_path(path)) != digest or _stamp(path) != stamp
                            or path.stat().st_nlink != 1 or not _closed_file(path)):
                        continue
                    path.unlink()
                    total += stamp[2]
                    part.rmdir()
                    folder.rmdir()  # Only succeeds after the last part.
                except (OSError, ValueError, KeyError, TypeError):
                    continue
    except (OSError, ValueError):
        pass
    return total


def pull_latest(root,*,key=None,token=None,progress=None):
    """Local only: apply authenticated packages to the latest local DB parent."""
    import duckdb
    from . import daily_action_holds
    from .ingestion import managed_lock,current_reader
    from .daily_delta_apply import apply_packages, _receipts
    from .us_price_history import receipt_scan_pending
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    with managed_lock(root/'daily-transport'):
        after=0;cursor_hash=None
        with current_reader(root) as current:
            if current is None:raise ValueError('A preserved local baseline is required; cloud contains no database')
            with duckdb.connect(current['resolved_path'],read_only=True) as db:
                if 'daily_delta_receipts' in {r[0] for r in db.execute('SHOW TABLES').fetchall()}:
                    row=db.execute("SELECT sequence,package_sha256 FROM daily_delta_receipts WHERE stream_id='price-daily-v1' ORDER BY sequence DESC LIMIT 1").fetchone()
                    if row:after,cursor_hash=row
                pending_replay=bool(daily_action_holds.read(db)) or receipt_scan_pending(db)
            receipts = _receipts(current) if after and (root/'daily-download').is_dir() else {}
        _retire_verified_downloads(root, receipts, key or os.environ.get('PRICE_DATA_KEY'))
        releases=list_packages(after_sequence=after,expected_cursor_hash=cursor_hash,token=token);applied=[]
        if releases:
            from .price_remediation import held_daily
            latest=package_metadata(releases[-1])
            held=dict(sequence=latest['sequence'],package_sha256=latest['package_sha256'])
            if held_daily(root,**held):
                return dict(status='WAITING_VALIDATION',reason='UNCHANGED_AUTHENTICATED_VALIDATION_FAILURE',
                    manifest=dict(current),transport='daily-delta-v1',applied_packages=[],
                    downloaded=False,cloud_database=False)
            # A later confirmation may resolve an earlier pending action.
            # Authenticate and stage the contiguous suffix, then validate actions
            # once against all of its raw evidence before committing any receipt.
            if progress:progress('DOWNLOADING')
            download_root=root/'daily-download'
            download_root.mkdir(parents=True,exist_ok=True)
            retained = _retained_downloads(download_root, releases)
            with tempfile.TemporaryDirectory(prefix='daily-suffix-',dir=download_root) as temporary:
                # Finish network and ciphertext checks before opening the writer.
                # Decode lazily so a backlog does not retain every payload in RAM.
                paths=[retained.get(package_metadata(release)['ciphertext_sha256'])
                       or download_package(release,Path(temporary)/str(index),asset_api=True)
                       for index,release in enumerate(releases)]
                payloads=(_open_download(release,path,key=key) for release,path in zip(releases,paths))
                first=next(payloads)
                suffix=chain((first,),payloads)
                del first
                if progress:progress('WAITING_WRITER')
                result=apply_packages(suffix,root,**({'progress':progress} if progress else {}))
            if result['status']=='WAITING_VALIDATION':
                held_daily(root,remember=True,diagnostic_sha256=result.get('diagnostic_sha256'),**held)
                return {**result,'transport':'daily-delta-v1','applied_packages':[],
                    'downloaded':True,'cloud_database':False}
            if result['status'] not in ('PUBLISHED','UNCHANGED','COMMITTED_RECOVERY_PENDING'):
                raise ValueError('Daily package local validation failed; previous database retained')
            if retained and result['status'] in ('PUBLISHED','UNCHANGED'):
                with current_reader(root,verify=False) as current:
                    receipts = _receipts(current)
                _retire_verified_downloads(root, receipts, key or os.environ.get('PRICE_DATA_KEY'))
            applied=[{'sequence':package_metadata(release)['sequence'],'status':result['status'],
                'package_sha256':package_metadata(release)['package_sha256']} for release in releases]
        else:
            if pending_replay:
                result=apply_packages((),root,**({'progress':progress} if progress else {}))
            else:
                with current_reader(root) as current:
                    result=dict(status='UNCHANGED',manifest=dict(current),applied_sequence=after)
        return {'manifest':result['manifest'],'transport':'daily-delta-v1','downloaded':bool(releases),
            'status':result['status'],'held_action_ranges':result.get('held_action_ranges',0),
            'action_holds':result.get('action_holds',[]),'applied_sequence':result.get('applied_sequence'),
            'unchanged':result['status']=='UNCHANGED' and not releases,'applied_packages':applied,'cloud_database':False}


def record_periodic_status(payload,*,now=None):
    """Small non-DB operating watermark prevents scheduled-workflow inactivity."""
    if os.environ.get('GITHUB_REF')!='refs/heads/main' or os.environ.get('GITHUB_EVENT_NAME') not in ('schedule','workflow_dispatch'):
        return {'recorded':False}
    now=now or datetime.now(timezone.utc)
    head=_api('GET','/commits/main')
    last=datetime.fromisoformat(head['commit']['committer']['date'].replace('Z','+00:00'))
    if (now-last).total_seconds()<25*86400:return {'recorded':False}
    path='/contents/.github/price-pipeline-status.json'
    try:old=_api('GET',path)
    except RuntimeError as exc:
        if 'HTTP 404' not in str(exc):raise
        old={}
    from .daily_delta_codec import package_digest
    record=dict(last_validated_at=now.isoformat(),sequence=payload['sequence'],
        package_sha256=package_digest(payload),watermarks=payload['state']['watermarks'],cloud_database=False)
    update=dict(message='Record verified daily package status',branch='main',
        content=base64.b64encode((json.dumps(record,sort_keys=True,indent=2)+'\n').encode()).decode())
    if old.get('sha'):update['sha']=old['sha']
    _api('PUT',path,payload=update)
    return {'recorded':True}
