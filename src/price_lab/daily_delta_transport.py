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
_HEX=re.compile(r'[0-9a-f]{64}')
_DISCOVERY_ATTEMPTS=3
TRANSIENT_DOWNLOAD_HTTP_STATUSES=(408,500,502,503,504)


class PackageDownloadHTTPError(RuntimeError):
    def __init__(self, status_code):
        super().__init__('Package download HTTP failure')
        self.status_code = status_code


class _IncompleteDiscovery(ValueError):
    def __init__(self,message,*,empty_catalog=False):
        super().__init__(message)
        self.empty_catalog=empty_catalog


def _confirmed_discovery(discover,*,confirm_empty=False):
    # A successful HTTP response can be a transient incomplete listing. Each
    # confirmation starts over; never assemble a log from different snapshots.
    all_empty=True;last_incomplete=None
    for attempt in range(_DISCOVERY_ATTEMPTS):
        try:result=discover()
        except _IncompleteDiscovery as exc:
            all_empty=all_empty and exc.empty_catalog
            if not exc.empty_catalog:last_incomplete=exc
            if attempt==_DISCOVERY_ATTEMPTS-1:
                message='Daily package catalog unavailable after repeated empty listings' if all_empty else str(last_incomplete or exc)
                raise ValueError(message) from None
        else:
            if result:return result
            # Empty follow-up responses cannot erase an already observed gap.
            if last_incomplete is not None:
                if attempt==_DISCOVERY_ATTEMPTS-1:raise ValueError(str(last_incomplete)) from None
            elif not confirm_empty or attempt==_DISCOVERY_ATTEMPTS-1:return result


def package_tag(sequence,digest):
    if type(sequence) is not int or sequence<1 or not isinstance(digest,str) or not _HEX.fullmatch(digest):
        raise ValueError('Invalid daily package identity')
    return f'delta-daily-{sequence:012d}-{digest}'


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
        raise RuntimeError('Daily package API transport failed') from None
    if response.status_code not in (200,201,204):
        raise RuntimeError(f'Daily package API failed: HTTP {response.status_code}')
    try:result=response.json() if response.content else {}
    except (ValueError,TypeError):raise ValueError('Invalid daily package API response') from None
    return (result,response.headers.get('Date')) if include_date else result


def package_metadata(release):
    if not isinstance(release,dict) or release.get('draft') or release.get('prerelease'):
        raise ValueError('Only published daily packages are accepted')
    body=release.get('body')
    if not isinstance(body,str) or len(body.encode('utf-8'))>16000:
        raise ValueError('Invalid daily package description')
    try:meta=json.loads(body)
    except (ValueError,TypeError):raise ValueError('Invalid daily package description') from None
    if (not isinstance(meta,dict) or meta.get('purpose')!=PURPOSE or
            meta.get('schema_version')!=1 or meta.get('ready') is not True or
            meta.get('stream_id')!='price-daily-v1'):
        raise ValueError('Invalid daily package purpose')
    sequence=meta.get('sequence');digest=meta.get('package_sha256')
    if release.get('tag_name')!=package_tag(sequence,digest):
        raise ValueError('Daily package tag does not match content identity')
    previous=meta.get('previous_package_sha256')
    if ((sequence==1 and previous is not None) or
            (sequence>1 and (not isinstance(previous,str) or not _HEX.fullmatch(previous)))):
        raise ValueError('Invalid daily package predecessor')
    cipher=meta.get('ciphertext_sha256')
    if not isinstance(cipher,str) or not _HEX.fullmatch(cipher):
        raise ValueError('Invalid daily package ciphertext hash')
    assets=release.get('assets')
    if not isinstance(assets,list) or len(assets)!=1 or not isinstance(assets[0],dict):
        raise ValueError('Daily package must contain one encrypted payload')
    asset=assets[0]
    if (asset.get('name')!=ASSET or type(asset.get('id')) is not int or asset['id']<1
            or type(asset.get('size')) is not int or not 0<asset['size']<=MAX_ASSET_BYTES):
        raise ValueError('Invalid daily package asset')
    parsed=urlsplit(asset.get('browser_download_url',''))
    expected='/'+REPOSITORY+'/releases/download/'+release['tag_name']+'/'+ASSET
    if (parsed.scheme!='https' or parsed.netloc!='github.com' or parsed.path!=expected
            or parsed.query or parsed.fragment):
        raise ValueError('Invalid daily package download URL')
    return meta


def list_packages(*,after_sequence=0,expected_cursor_hash=None,max_pages=MAX_PAGES,token=None):
    return _confirmed_discovery(lambda:_list_packages(after_sequence=after_sequence,
        expected_cursor_hash=expected_cursor_hash,max_pages=max_pages,token=token),
        confirm_empty=not after_sequence)


def _list_packages(*,after_sequence,expected_cursor_hash,max_pages,token):
    if type(after_sequence) is not int or after_sequence<0 or not 1<=max_pages<=MAX_PAGES:
        raise ValueError('Invalid daily package discovery bounds')
    if after_sequence and (not isinstance(expected_cursor_hash,str) or not _HEX.fullmatch(expected_cursor_hash)):
        raise ValueError('Applied daily cursor hash is required')
    found={};seen_sequences={};reached_cursor=False;matched_cursor=False;latest_remote=0;listed=False
    for page in range(1,max_pages+1):
        rows=_api('GET',f'/releases?per_page=100&page={page}',token=token)
        if not isinstance(rows,list) or len(rows)>100:raise ValueError('Invalid daily package listing')
        listed=listed or bool(rows)
        for release in rows:
            if not isinstance(release,dict):raise ValueError('Invalid daily package listing')
            if not str(release.get('tag_name','')).startswith('delta-daily-'):continue
            # Incomplete uploads are not committed log entries.
            if release.get('draft') or release.get('prerelease'):continue
            meta=package_metadata(release);sequence=meta['sequence'];digest=meta['package_sha256']
            latest_remote=max(latest_remote,sequence)
            if sequence in seen_sequences and seen_sequences[sequence]!=digest:
                raise ValueError('Conflicting daily packages at one sequence')
            seen_sequences[sequence]=digest
            if sequence<=after_sequence:
                reached_cursor=True
                if sequence==after_sequence:
                    if digest!=expected_cursor_hash:raise ValueError('Remote daily cursor conflicts with locally applied content')
                    matched_cursor=True
            else:found[sequence]=release
        if len(rows)<100 or reached_cursor:break
    else:
        raise ValueError('Daily package discovery bound reached; earlier pages required')
    if after_sequence and latest_remote<after_sequence:
        raise _IncompleteDiscovery('Remote daily package rollback detected',empty_catalog=not listed)
    if after_sequence and not matched_cursor:raise _IncompleteDiscovery('Applied daily cursor is missing from the remote log')
    ordered=[found[k] for k in sorted(found)]
    expected=after_sequence+1
    previous=None
    for release in ordered:
        meta=package_metadata(release)
        if meta['sequence']!=expected:raise _IncompleteDiscovery('Daily package sequence gap')
        if previous and meta['previous_package_sha256']!=previous:
            raise ValueError('Daily package predecessor mismatch')
        previous=meta['package_sha256'];expected+=1
    return ordered


def newest_package(*,token=None):
    return _confirmed_discovery(lambda:_newest_package(token=token),confirm_empty=True)


def _newest_package(*,token):
    # A producer needs only the latest authenticated state, not the complete log.
    for page in range(1,MAX_PAGES+1):
        rows=_api('GET',f'/releases?per_page=100&page={page}',token=token)
        if not isinstance(rows,list) or len(rows)>100:raise ValueError('Invalid daily package listing')
        found=[]
        for release in rows:
            if not isinstance(release,dict):raise ValueError('Invalid daily package listing')
            if str(release.get('tag_name','')).startswith('delta-daily-') and not release.get('draft') and not release.get('prerelease'):
                found.append((package_metadata(release)['sequence'],release))
        if found:
            top=max(n for n,_ in found);matches=[r for n,r in found if n==top]
            if len({package_metadata(r)['package_sha256'] for r in matches})!=1:
                raise ValueError('Conflicting latest daily package')
            return matches[0]
        if len(rows)<100:return None
    raise ValueError('Latest daily package discovery bound reached; refusing a new bootstrap')


def asset_download_request(asset, *, asset_api):
    hosts=('github.com','release-assets.githubusercontent.com')
    if asset_api:
        return (f"{API}/releases/assets/{asset['id']}",
                {'headers':{'Accept':'application/octet-stream','Cache-Control':'no-cache'}},
                (*hosts,'api.github.com'))
    return asset['browser_download_url'],{},hosts


def download_package(release,directory,*,asset_api=False):
    meta=package_metadata(release);asset=release['assets'][0]
    directory=Path(directory);directory.mkdir(parents=True,exist_ok=True)
    target=directory/ASSET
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
                    raise ValueError('Invalid daily package redirect')
                with target.open('wb') as out:
                    for block in response.iter_content(1024*1024):
                        total+=len(block)
                        if total>asset['size']:raise ValueError('Daily package exceeds declared size')
                        out.write(block);digest.update(block)
            if total!=asset['size']:raise ValueError('Incomplete daily package download')
            if digest.hexdigest()!=meta['ciphertext_sha256']:raise ValueError('Daily package ciphertext hash mismatch')
            return target
        except requests.exceptions.SSLError:
            raise RuntimeError('Daily package TLS verification failed') from None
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
            if attempt==2:raise requests.ConnectionError('Daily package download exhausted retries') from None
            time.sleep(attempt+1)
    raise RuntimeError('Daily package download failed')


def load_package(release,work_root,*,key=None,asset_api=False):
    Path(work_root).mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='daily-read-',dir=work_root) as temporary:
        return _open_download(release,download_package(release,temporary,asset_api=asset_api),key=key)


def _open_download(release,path,*,key):
    from .daily_delta_codec import open_package,package_digest
    meta=package_metadata(release)
    payload=open_package(path,key=key or os.environ.get('PRICE_DATA_KEY'))
    if (package_digest(payload)!=meta['package_sha256'] or
            any(payload.get(k)!=meta.get(k) for k in ('sequence','stream_id','previous_package_sha256'))):
        raise ValueError('Authenticated daily package metadata mismatch')
    return payload


def publish_package(payload,*,key=None,token=None,work_root=None):
    from .daily_delta_codec import validate_payload,package_digest,seal_package
    validate_payload(payload);digest=package_digest(payload)
    tag=package_tag(payload['sequence'],digest)
    try:old=_api('GET','/releases/tags/'+tag,token=token)
    except RuntimeError as exc:
        if 'HTTP 404' not in str(exc):raise
        old=None
    if old and not old.get('draft'):
        meta=package_metadata(old)
        if meta['package_sha256']!=digest:raise ValueError('Immutable daily package collision')
        return {'release_url':old['html_url'],'tag':tag,'unchanged':True,'sequence':payload['sequence'],'package_sha256':digest}
    latest=newest_package(token=token)
    parent=package_metadata(latest) if latest else None
    if (payload['sequence']!=(parent['sequence']+1 if parent else 1) or
            payload.get('previous_package_sha256')!=(parent['package_sha256'] if parent else None)):
        conflict=ValueError('Daily log advanced; collect again from the authenticated latest state')
        conflict.publication_conflict=dict(package_sequence=payload['sequence'],
            expected_parent_sequence=payload['sequence']-1,
            discovered_head_sequence=parent['sequence'] if parent else None,
            predecessor_matches=payload.get('previous_package_sha256')==(parent['package_sha256'] if parent else None))
        raise conflict
    Path(work_root or tempfile.gettempdir()).mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='daily-publish-',dir=work_root) as temporary:
        path=Path(temporary)/ASSET;sealed=seal_package(payload,path,key=key or os.environ.get('PRICE_DATA_KEY'))
        body=dict(purpose=PURPOSE,schema_version=1,ready=False,stream_id='price-daily-v1',
            sequence=payload['sequence'],package_sha256=digest,
            previous_package_sha256=payload.get('previous_package_sha256'),
            ciphertext_sha256=sealed['ciphertext_sha256'])
        if old:
            if old.get('tag_name')!=tag:raise ValueError('Daily draft identity mismatch')
            for asset in old.get('assets',[]):_api('DELETE','/releases/assets/'+str(asset['id']),token=token)
            release=old
        else:
            release=_api('POST','/releases',token=token,payload=dict(tag_name=tag,name=tag,
                target_commitish='main',draft=True,prerelease=False,body=json.dumps(body,separators=(',',':'))))
        if not release.get('draft') or release.get('tag_name')!=tag:raise ValueError('Daily draft identity mismatch')
        common=dict(tag_name=tag,name=tag,target_commitish='main')
        _api('PATCH','/releases/'+str(release['id']),token=token,
            payload={**common,'body':json.dumps(body,separators=(',',':'))})
        with path.open('rb') as stream:
            uploaded=_api('POST',release['upload_url'].split('{')[0]+'?name='+ASSET,token=token,stream=stream)
        if uploaded.get('name')!=ASSET or uploaded.get('size')!=path.stat().st_size:
            raise ValueError('Daily package upload receipt mismatch')
        body['ready']=True
        published=_api('PATCH','/releases/'+str(release['id']),token=token,payload={**common,
            'body':json.dumps(body,separators=(',',':')),'draft':False,'make_latest':'true'})
        meta=package_metadata(published)
        if meta['package_sha256']!=digest:raise ValueError('Published daily package identity mismatch')
    return {'release_url':published['html_url'],'tag':tag,'unchanged':False,
        'sequence':payload['sequence'],'package_sha256':digest,'ciphertext_bytes':uploaded['size']}


def pull_latest(root,*,key=None,token=None,progress=None):
    """Local only: apply authenticated packages to the latest local DB parent."""
    import duckdb
    from . import daily_action_holds
    from .ingestion import managed_lock,current_reader
    from .daily_delta_apply import apply_packages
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
            with tempfile.TemporaryDirectory(prefix='daily-suffix-',dir=download_root) as temporary:
                # Finish network and ciphertext checks before opening the writer.
                # Decode lazily so a backlog does not retain every payload in RAM.
                paths=[download_package(release,Path(temporary)/str(index),asset_api=True)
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
