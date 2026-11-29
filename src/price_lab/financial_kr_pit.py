"""Bounded neutral extraction from an exact-receipt OpenDART XBRL ZIP.

This does not certify public availability or select accounting metrics. The
caller must bind the immutable ZIP to the requested receipt and independently
prove its public timing and revision before making any PIT claim.
"""
from datetime import date
from decimal import Decimal, InvalidOperation
from io import BytesIO
from pathlib import PurePosixPath
import re
import xml.etree.ElementTree as ET
import zipfile

_X='http://www.xbrl.org/2003/instance'
_D='http://xbrl.org/2006/xbrldi'
_ISO='http://www.xbrl.org/2003/iso4217'
_ENTITY_SCHEME='http://dart.fss.or.kr/ifrs/CIK'
LEGACY_IFRS_NAMESPACE='http://xbrl.iasb.org/taxonomy/2010-04-30/ifrs'
_MAX=64*1024*1024


def _instance(body):
    if not isinstance(body,bytes) or len(body)>_MAX or not body.startswith(b'PK'):
        raise ValueError('Bounded XBRL ZIP required')
    try:
        with zipfile.ZipFile(BytesIO(body)) as archive:
            members=[m for m in archive.infolist() if not m.is_dir() and m.filename.lower().endswith('.xbrl')]
            if len(members)!=1:raise ValueError('One XBRL instance required')
            m=members[0];name=m.filename.replace('\\','/')
            if PurePosixPath(name).name!=name or m.flag_bits&1 or m.file_size>_MAX:
                raise ValueError('Unsafe XBRL instance')
            with archive.open(m) as stream:raw=stream.read(_MAX+1)
    except (OSError,zipfile.BadZipFile,RuntimeError,EOFError) as exc:
        raise ValueError('Invalid XBRL ZIP') from exc
    if len(raw)>_MAX or b'\x00' in raw or re.search(br'<!\s*(?:DOCTYPE|ENTITY)\b',raw,re.I):
        raise ValueError('Unsafe XBRL XML')
    return raw


def extract_xbrl_candidates(body, *, corp_code):
    """Return exact source facts, preserving dimensions and unknown scope.

    Currency and per-share units are recognized only from their XML measures;
    unsupported units remain None. No source date or filing timestamp is
    inferred from a report code. Other entity contexts are not admitted.
    """
    if not isinstance(corp_code,str) or not re.fullmatch(r'[0-9]{8}',corp_code):
        raise ValueError('Exact OpenDART corporate identity required')
    raw=_instance(body);namespaces={}
    try:
        for _,(prefix,uri) in ET.iterparse(BytesIO(raw),events=('start-ns',)):
            if prefix in namespaces and namespaces[prefix]!=uri:raise ValueError('Rebound XBRL prefix')
            namespaces[prefix]=uri
        root=ET.fromstring(raw)
    except ET.ParseError as exc:raise ValueError('Invalid XBRL XML') from exc
    if root.tag!='{'+_X+'}xbrl':raise ValueError('XBRL instance root required')
    def qname(value):
        value=(value or '').strip()
        if ':' not in value:return None
        prefix,local=value.split(':',1)
        return '{'+namespaces[prefix]+'}'+local if prefix in namespaces and local else None
    contexts={}
    for item in root.findall('{'+_X+'}context'):
        key=item.get('id');entity=item.find('{'+_X+'}entity');period=item.find('{'+_X+'}period')
        if not key or key in contexts:raise ValueError('Duplicate or missing context identity')
        ident=entity.find('{'+_X+'}identifier') if entity is not None else None
        if ident is None or ident.get('scheme')!=_ENTITY_SCHEME or (ident.text or '').strip()!=corp_code:
            contexts[key]=None;continue
        instant=period.findtext('{'+_X+'}instant') if period is not None else None
        start=period.findtext('{'+_X+'}startDate') if period is not None else None
        end=period.findtext('{'+_X+'}endDate') if period is not None else None
        try:
            if instant and not start and not end:first=None;last=date.fromisoformat(instant);kind='instant'
            elif not instant and start and end:
                first=date.fromisoformat(start);last=date.fromisoformat(end);kind='duration'
                if first>last:raise ValueError('Invalid XBRL duration')
            else:contexts[key]=None;continue
        except (TypeError,ValueError):contexts[key]=None;continue
        dims={};ambiguous=False
        for member in item.iter():
            if member.tag not in ('{'+_D+'}explicitMember','{'+_D+'}typedMember'):continue
            axis=qname(member.get('dimension'))
            value=qname(member.text) if member.tag.endswith('}explicitMember') else None
            if not axis or axis in dims:ambiguous=True;break
            dims[axis]=value
        if ambiguous:contexts[key]=None;continue
        axes=[axis for axis in dims if axis.endswith('}ConsolidatedAndSeparateFinancialStatementsAxis')
              and (axis.startswith(('{https://xbrl.ifrs.org/taxonomy/','{http://xbrl.ifrs.org/taxonomy/'))
                   or axis=='{'+LEGACY_IFRS_NAMESPACE+'}ConsolidatedAndSeparateFinancialStatementsAxis')]
        scope='unknown'
        if len(axes)==1:
            axis=axes[0];value=dims[axis]
            if value==axis.rsplit('}',1)[0]+'}ConsolidatedMember':scope='consolidated'
            elif value==axis.rsplit('}',1)[0]+'}SeparateMember':scope='separate'
        contexts[key]=dict(entity_identifier=corp_code,period_kind=kind,period_start=first,
                           period_end=last,dimensions=dims,scope=scope)
    units={}
    for item in root.findall('{'+_X+'}unit'):
        key=item.get('id')
        if not key or key in units:raise ValueError('Duplicate or missing unit identity')
        direct=item.findall('{'+_X+'}measure')
        numerator=item.findall('{'+_X+'}divide/{'+_X+'}unitNumerator/{'+_X+'}measure')
        denominator=item.findall('{'+_X+'}divide/{'+_X+'}unitDenominator/{'+_X+'}measure')
        parts=[qname(x.text) for x in direct+numerator];denom=[qname(x.text) for x in denominator]
        unit=None
        if len(parts)==1 and parts[0] and parts[0].startswith('{'+_ISO+'}'):
            currency=parts[0].split('}',1)[1]
            if re.fullmatch('[A-Z]{3}',currency):
                if len(direct)==1 and not denom:unit=currency
                elif not direct and denom==['{'+_X+'}shares']:unit=currency+'/share'
        units[key]=(unit,parts,denom)
    result=[]
    for element in root.iter():
        context_id=element.get('contextRef');unit_id=element.get('unitRef')
        context=contexts.get(context_id);unit=units.get(unit_id)
        if context is None or unit is None or not element.tag.startswith('{'):continue
        raw_value=(element.text or '').strip()
        try:value=Decimal(raw_value)
        except InvalidOperation:continue
        if not value.is_finite():continue
        decimals=element.get('decimals')
        if decimals is not None and decimals!='INF' and not re.fullmatch(r'[+-]?[0-9]+',decimals):continue
        result.append(dict(concept=element.tag,context_id=context_id,unit_ref=unit_id,unit=unit[0],
            unit_numerator=unit[1],unit_denominator=unit[2],value=value,raw_value=raw_value,
            decimals=decimals,**context))
        if len(result)>500000:raise ValueError('XBRL numeric candidate bound')
    if not any(context is not None for context in contexts.values()):raise ValueError('No matching XBRL entity context')
    return result
