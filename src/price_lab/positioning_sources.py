"""Public positioning inputs: fixed endpoints, bounded parsing, no DB or strategy.

Historical downloads are current vintages. A report/observation date is never
silently promoted to a historical publication timestamp.
"""
import calendar
import csv
from datetime import date, datetime, timedelta, timezone
import hashlib
import io
import json
import math
import re
import zipfile
from functools import lru_cache
import xml.etree.ElementTree as ET
from html.parser import HTMLParser
from .positioning_extensions import KINDS as EXTENSION_KINDS
# The allowlisted Actions package has no local importers, holdings files or DB.
# A broken installed importer must still fail loudly in the full application.
from importlib.util import find_spec
if find_spec(__package__+'.config') is None and find_spec(__package__+'.positioning_additions') is None:
    ADDITION_KINDS = frozenset()
else:
    from .positioning_additions import KINDS as ADDITION_KINDS

POLICY = 'public-positioning-v1'


@lru_cache(maxsize=32)
def _us_sessions(year):
    import exchange_calendars as calendars
    calendar=calendars.get_calendar('XNYS',start=f'{year}-01-01',end=f'{year}-12-31')
    return frozenset(x.date() for x in calendar.sessions if x.year==year)


def us_open_day(day):
    """Request expectation only; a closed session is never a zero observation."""
    if isinstance(day,str):day=date.fromisoformat(day)
    return day in _us_sessions(day.year)
@lru_cache(maxsize=32)
def _kr_sessions(year):
    import exchange_calendars as calendars
    calendar=calendars.get_calendar('XKRX',start=f'{year}-01-01',end=f'{year}-12-31')
    # KRX special closures missing in older exchange_calendars releases.
    return frozenset(x.date() for x in calendar.sessions if x.year==year)-{date(2026,6,3),date(2026,7,17)}


def kr_open_day(day):
    if isinstance(day,str):day=date.fromisoformat(day)
    return day in _kr_sessions(day.year)


TABLE = 'market_positioning_observations'
COVERAGE='market_positioning_coverage'
COVERAGE_SCHEMA=[(x,'VARCHAR') for x in ('observation_id','source_id','dataset','instrument','requested_start','requested_end','target_start',
    'first_returned','last_returned','status','expected_basis','retrieved_at','availability_basis','parser_revision')]+[
    ('returned_sessions','INTEGER'),('added_observations','INTEGER')]
REFERENCE_KINDS = frozenset(('POS_FRENCH','POS_AQR'))
KINDS = frozenset(('POS_FRED', 'POS_FRENCH', 'POS_COT', 'POS_FINRA_VOLUME',
                   'POS_FINRA_MARGIN', 'POS_OFR', 'POS_AQR', 'POS_PUTCALL', 'POS_CBOE_DAILY',
                   'POS_CRYPTO_FUNDING', 'POS_CRYPTO_OI', 'POS_CRYPTO_RATIO',
                   'POS_KRX_FLOW', 'POS_KRX_SHORT')) | EXTENSION_KINDS | ADDITION_KINDS
SCHEMA = [(name, 'VARCHAR') for name in (
    'observation_id', 'source_id', 'dataset', 'market', 'instrument', 'metric',
    'observation_date', 'observation_time', 'frequency', 'unit', 'dimensions',
    'available_at', 'availability_basis', 'retrieved_at', 'parser_revision', 'payload')]
SCHEMA.insert(10, ('value', 'DOUBLE'))
FRED = {'DGS2': 'percent', 'DGS10': 'percent', 'T10Y2Y': 'percentage_points',
        'DFF': 'percent', 'DTWEXBGS': 'index', 'NFCI': 'index', 'STLFSI4': 'index',
        'ICSA': 'persons', 'WALCL': 'million_USD', 'RRPONTSYD': 'billion_USD',
        'BAMLH0A0HYM2': 'percentage_points'}
FRENCH = {'FF3_DAILY': 'F-F_Research_Data_Factors_daily_CSV.zip',
          'FF5_DAILY': 'F-F_Research_Data_5_Factors_2x3_daily_CSV.zip',
          'MOM_DAILY': 'F-F_Momentum_Factor_daily_CSV.zip',
          'INDUSTRY49_DAILY': '49_Industry_Portfolios_daily_CSV.zip'}
OFR = ('FPF-ALLQHF_GAV_SUM', 'FPF-ALLQHF_NAV_SUM',
       'FPF-ALLQHF_GAVN10_BORROWING_PERCENT', 'FPF-ALLQHF_GAVN10_CASHRATIO_AVERAGE')
CRYPTO = ('BTCUSDT', 'ETHUSDT')
FINRA_CONSOLIDATED_START = '2018-08-01'
KRX_INVESTORS = {'9000':'foreign','7050':'institution_total','8000':'individual',
                 '1000':'financial_investment'}
PBASE = 'https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/'
SBASE = 'https://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd'


def _canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def task(kind, entity, day, page=0):
    if kind in ADDITION_KINDS:
        from .positioning_additions import task as addition_task
        return addition_task(kind,entity,day,page)
    if kind in EXTENSION_KINDS:
        from .positioning_extensions import task as extension_task
        return extension_task(kind,entity,day,page)
    if kind not in KINDS or type(page) is not int or page != 0:
        raise ValueError('Unsupported positioning task')
    d = date.fromisoformat(day)
    if not '2010-01-01' <= day <= '2099-12-31':
        raise ValueError('Positioning date bound')
    params = {}; method = 'GET'
    if kind == 'POS_FRED':
        if entity not in FRED: raise ValueError('Fixed FRED series required')
        url = 'https://fred.stlouisfed.org/graph/fredgraph.csv'
        params = dict(id=entity, cosd='2010-01-01', coed=day)
    elif kind == 'POS_FRENCH':
        if entity not in FRENCH: raise ValueError('Fixed French archive required')
        url = 'https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/' + FRENCH[entity]
    elif kind == 'POS_COT':
        if not re.fullmatch(r'20[0-9]{2}', entity) or not 2010 <= int(entity) <= d.year:
            raise ValueError('Historical TFF year required')
        url = 'https://www.cftc.gov/files/dea/history/fut_fin_txt_' + entity + '.zip'
    elif kind == 'POS_FINRA_VOLUME':
        if entity != 'CNMS': raise ValueError('Consolidated FINRA facility file required')
        url = 'https://cdn.finra.org/equity/regsho/daily/CNMSshvol' + day.replace('-', '') + '.txt'
    elif kind == 'POS_FINRA_MARGIN':
        if entity != 'MARGIN': raise ValueError('Fixed margin file required')
        url = 'https://www.finra.org/sites/default/files/2021-03/margin-statistics.xlsx'
    elif kind == 'POS_OFR':
        if entity not in OFR: raise ValueError('Fixed OFR mnemonic required')
        url = 'https://data.financialresearch.gov/hf/v1/series/full'
        params = dict(mnemonic=entity)
    elif kind == 'POS_AQR':
        if entity != 'TSMOM': raise ValueError('Fixed AQR research archive required')
        url = 'https://www.aqr.com/-/media/AQR/Documents/Insights/Data-Sets/Time-Series-Momentum-Factors-Monthly.xlsx'
    elif kind == 'POS_PUTCALL':
        if entity not in ('totalpc', 'equitypc', 'indexpc'): raise ValueError('Fixed Cboe aggregate required')
        url = PBASE + entity + '.csv'
    elif kind == 'POS_CBOE_DAILY':
        if entity!='AGGREGATE' or day<'2019-10-07': raise ValueError('Dated Cboe aggregate required')
        url='https://www.cboe.com/markets/us/options/market-statistics/daily'
        params=dict(dt=day)
    elif kind.startswith('POS_CRYPTO_'):
        if entity not in CRYPTO: raise ValueError('Fixed crypto contract required')
        host = 'https://fapi.binance.com'
        if kind == 'POS_CRYPTO_FUNDING':
            if d.day != 1: raise ValueError('Funding month boundary required')
            end = date(d.year + (d.month == 12), 1 if d.month == 12 else d.month + 1, 1)
            def millis(v): return int(datetime(v.year, v.month, v.day, tzinfo=timezone.utc).timestamp()*1000)
            url = host + '/fapi/v1/fundingRate'
            params = dict(symbol=entity, startTime=millis(d), endTime=millis(end)-1, limit=1000)
        else:
            path = 'openInterestHist' if kind == 'POS_CRYPTO_OI' else 'globalLongShortAccountRatio'
            url = host + '/futures/data/' + path
            # OI/ratio APIs only retain a recent window. Keep dated captures.
            params = dict(symbol=entity, period='1d', limit=30,
                          endTime=int(datetime(d.year,d.month,d.day,tzinfo=timezone.utc).timestamp()*1000)+86399999)
    elif kind == 'POS_KRX_FLOW':
        if entity not in KRX_INVESTORS: raise ValueError('Fixed KRX investor group required')
        url = SBASE; method = 'POST'
        params = dict(bld='dbms/MDC/STAT/standard/MDCSTAT02401', locale='ko_KR',
                      mktId='ALL', invstTpCd=entity, strtDd=day.replace('-', ''),
                      endDd=day.replace('-', ''), share='1', money='1', csvxls_isNo='false')
    else:
        if entity not in ('STK', 'KSQ'): raise ValueError('Fixed KRX market required')
        url = SBASE; method = 'POST'
        params = dict(bld='dbms/MDC/STAT/srt/MDCSTAT30101', locale='ko_KR', mktId=entity,
                      trdDd=day.replace('-', ''), secugrpId='STMFRTSCIFDRFS',
                      share='1', money='1', csvxls_isNo='false')
    return dict(source='market_reference', kind=kind, entity=entity, requested_date=day,
                page=0, method=method, url=url, params=params)


def planned(bootstrap, state, now):
    """A small fair lane: recent snapshots first, bounded resumable history.

    Already queued tasks are owned by the caller. Cursors advance only through
    checked tasks, never simply because a proposal was made or a file failed.
    """
    if not bootstrap.get('positioning_enabled', False): return []
    through = bootstrap['through']; end = date.fromisoformat(through)
    pending = {hashlib.sha256(_canonical(t).encode()).hexdigest() for t in state['pending']}
    checked = state['checked']; result = []
    def add(kind, entity, day, refresh=False):
        t = task(kind, entity, day); key = hashlib.sha256(_canonical(t).encode()).hexdigest()
        old = checked.get(key)
        if key in pending: return
        if old:
            if not refresh: return
            stamp = old.get('checked_at', old.get('retry_at', ''))
            if stamp and stamp > (now - timedelta(days=1)).isoformat(): return
            if old.get('retry_at', '') > now.isoformat(): return
        result.append(t); pending.add(key)
    # Keep static large archives on a monthly request identity. Revised bytes
    # are new evidence; an unchanged body is deduplicated by the transport.
    month = through[:7] + '-01'
    for entity in FRED: add('POS_FRED', entity, through)
    if bootstrap.get('research_reference_files',False):
        for entity in FRENCH: add('POS_FRENCH', entity, month, True)
        add('POS_AQR', 'TSMOM', month, True)
    add('POS_FINRA_MARGIN', 'MARGIN', month, True)
    for entity in OFR: add('POS_OFR', entity, month, True)
    for entity in ('totalpc', 'equitypc', 'indexpc'): add('POS_PUTCALL', entity, month, True)
    add('POS_COT', str(end.year), through, True)
    # A bounded recent overlap catches publication delays and corrections.
    recent = [end-timedelta(days=i) for i in range(7) if (end-timedelta(days=i)).weekday()<5]
    for d in recent:
        if not us_open_day(d):continue
        add('POS_FINRA_VOLUME', 'CNMS', d.isoformat(), True)
        add('POS_CBOE_DAILY', 'AGGREGATE', d.isoformat(), True)
    for entity in CRYPTO:
        add('POS_CRYPTO_OI', entity, through)
        add('POS_CRYPTO_RATIO', entity, through)
        add('POS_CRYPTO_FUNDING', entity, month, True)
    # A denied KRX host is left on its existing persisted cooldown; never
    # exchange cookies or rotate hosts to bypass it.
    for entity in ('9000', '7050', '8000'): add('POS_KRX_FLOW', entity, recent[0].isoformat(), True)
    for entity in ('STK', 'KSQ'): add('POS_KRX_SHORT', entity, recent[0].isoformat(), True)
    for year in range(end.year-1, 2009, -1): add('POS_COT', str(year), f'{year}-12-31')
    # Admit at most one history block ahead per provider. Empty/error tasks
    # remain explicit checked outcomes and are not falsely marked collected.
    cursors = state['cursors'].setdefault('positioning', {})
    d = date.fromisoformat(max(cursors.get('finra_day', FINRA_CONSOLIDATED_START),FINRA_CONSOLIDATED_START))
    for _ in range(4000):
        key = hashlib.sha256(_canonical(task('POS_FINRA_VOLUME', 'CNMS', d.isoformat())).encode()).hexdigest()
        if us_open_day(d) and key not in checked: break
        d += timedelta(days=1)
        if d > end: break
    cursors['finra_day'] = d.isoformat()
    if d <= end: add('POS_FINRA_VOLUME', 'CNMS', d.isoformat())
    d = date.fromisoformat(cursors.get('cboe_day', '2019-10-07'))
    for _ in range(4000):
        key=hashlib.sha256(_canonical(task('POS_CBOE_DAILY','AGGREGATE',d.isoformat())).encode()).hexdigest()
        if us_open_day(d) and key not in checked: break
        d+=timedelta(days=1)
        if d>end:break
    cursors['cboe_day']=d.isoformat()
    if d<=end:add('POS_CBOE_DAILY','AGGREGATE',d.isoformat())
    for entity in CRYPTO:
        d = date.fromisoformat(cursors.get('funding_'+entity, '2021-01-01'))
        for _ in range(1200):
            key = hashlib.sha256(_canonical(task('POS_CRYPTO_FUNDING', entity, d.isoformat())).encode()).hexdigest()
            if key not in checked: break
            d = date(d.year+(d.month==12), 1 if d.month==12 else d.month+1, 1)
            if d > end: break
        cursors['funding_'+entity] = d.isoformat()
        if d <= end: add('POS_CRYPTO_FUNDING', entity, d.isoformat())
    return result


def _number(value, *, missing=('', '.', '-', '--', 'NA', 'N/A')):
    if value is None or str(value).strip() in missing: return None
    if isinstance(value, bool): raise ValueError('Boolean positioning value')
    try: result = float(str(value).strip().replace(',', ''))
    except (ValueError, TypeError, OverflowError): raise ValueError('Invalid positioning number') from None
    if not math.isfinite(result): raise ValueError('Nonfinite positioning value')
    return result


def _zip(body):
    if not isinstance(body, bytes) or len(body)>28*1024**2: raise ValueError('Positioning archive body bound')
    try:
        archive = zipfile.ZipFile(io.BytesIO(body))
        entries = archive.infolist()
        if not entries or len(entries)>100 or sum(x.file_size for x in entries)>120*1024**2:
            raise ValueError('Positioning decompression bound')
        if any(x.flag_bits & 1 for x in entries): raise ValueError('Encrypted positioning archive')
        return archive
    except zipfile.BadZipFile: raise ValueError('Positioning ZIP required') from None


def _text_archive(body):
    with _zip(body) as archive:
        names = [x for x in archive.namelist() if x.lower().endswith(('.csv','.txt')) and not x.startswith('__MACOSX/')]
        if len(names)!=1: raise ValueError('One positioning text member required')
        return archive.read(names[0]).decode('utf-8-sig')


def _xml(raw):
    if b'\x00' in raw or re.search(br'<!\s*(?:DOCTYPE|ENTITY)\b', raw, re.I): raise ValueError('Unsafe positioning XML')
    return ET.fromstring(raw)


def _xlsx(body):
    """Read values only, preserving sparse columns; never execute workbook code."""
    ns = {'m':'http://schemas.openxmlformats.org/spreadsheetml/2006/main'}
    relns = '{http://schemas.openxmlformats.org/package/2006/relationships}'
    with _zip(body) as z:
        shared = ([''.join(x.itertext()) for x in _xml(z.read('xl/sharedStrings.xml'))]
                  if 'xl/sharedStrings.xml' in z.namelist() else [])
        book = _xml(z.read('xl/workbook.xml'))
        props = book.find('m:workbookPr', ns)
        if props is not None and props.get('date1904') in ('1','true'):
            raise ValueError('Unsupported workbook date system')
        rels = {x.get('Id'):x.get('Target') for x in _xml(z.read('xl/_rels/workbook.xml.rels'))
                if x.tag == relns+'Relationship' and not x.get('TargetMode')}
        for sheet in book.findall('m:sheets/m:sheet', ns):
            rid = sheet.get('{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id')
            target = rels.get(rid, '')
            name = target.lstrip('/') if target.startswith('/xl/') else 'xl/'+target
            if '..' in name.split('/') or not re.fullmatch(r'xl/worksheets/sheet[0-9]+\.xml', name):
                continue
            rows = []
            for row in _xml(z.read(name)).findall('m:sheetData/m:row', ns):
                values = {}
                for cell in row:
                    ref = cell.get('r',''); match = re.fullmatch(r'([A-Z]{1,3})[0-9]+', ref)
                    if not match: raise ValueError('Workbook cell identity')
                    col = 0
                    for char in match[1]: col = col*26 + ord(char)-64
                    if col>256: raise ValueError('Workbook column bound')
                    value = cell.findtext('m:v', default='', namespaces=ns)
                    typ = cell.get('t')
                    if typ=='s': value = shared[int(value)]
                    elif typ=='inlineStr': value = ''.join(cell.find('m:is',ns).itertext())
                    values[col-1] = value
                rows.append([values.get(i, '') for i in range(max(values, default=-1)+1)])
            yield sheet.get('name',''), rows


def _date(value):
    s = str(value).strip()
    if re.fullmatch(r'\d{8}', s): return datetime.strptime(s,'%Y%m%d').date().isoformat()
    if re.fullmatch(r'\d{4}-\d{2}', s):
        y,m = map(int,s.split('-')); return date(y,m,calendar.monthrange(y,m)[1]).isoformat()
    if re.fullmatch(r'\d{5}(?:\.0+)?', s):
        return (date(1899,12,30)+timedelta(days=int(float(s)))).isoformat()
    for fmt in ('%Y-%m-%d','%m/%d/%Y','%Y/%m/%d'):
        try: return datetime.strptime(s,fmt).date().isoformat()
        except ValueError: pass
    raise ValueError('Positioning observation date required')


def records(request, body, *, finra_legacy=False):
    """Yield source values. No guessed positions, returns, publication or zeros."""
    kind, entity, day = request['kind'], request['entity'], request['requested_date']
    if kind in EXTENSION_KINDS and not (kind=='POS_FINRA_FACILITY' and finra_legacy):
        from .positioning_extensions import records as extension_records
        yield from extension_records(request,body)
        return
    def row(instrument, metric, observed, value, unit, frequency='daily', dimensions=None, raw=None, stamp=None):
        d = _date(observed)
        v = _number(value)
        if v is None: return None
        if not '1900-01-01'<=d<='2099-12-31': raise ValueError('Observation date bound')
        return dict(instrument=str(instrument), metric=metric, observation_date=d,
                    observation_time=stamp, value=v, unit=unit, frequency=frequency,
                    dimensions=_canonical(dimensions or {}), payload=_canonical(raw or {}))
    if kind=='POS_FRED':
        reader = csv.DictReader(io.StringIO(body.decode('utf-8-sig')))
        if reader.fieldnames not in (['observation_date',entity],['DATE',entity]): raise ValueError('FRED series schema')
        for r in reader:
            if r[reader.fieldnames[0]]>day: raise ValueError('FRED future observation')
            yield row(entity,'level',r[reader.fieldnames[0]],r[entity],FRED[entity],frequency='source_period',raw=r)
    elif kind in ('POS_FINRA_VOLUME','POS_FINRA_FACILITY'):
        from .positioning_extensions import reviewed_facility_lines
        lines=reviewed_facility_lines(request,body)
        if lines is None:
            lines=body.decode('utf-8-sig').splitlines()
            if len(lines)<2 or not re.fullmatch(r'[0-9]+',lines[-1].strip()):
                raise ValueError('FINRA short-volume count trailer required')
            if int(lines[-1].strip())!=len(lines)-2:
                raise ValueError('FINRA short-volume incomplete file')
            lines.pop()
        reader = csv.DictReader(io.StringIO('\n'.join(lines)),delimiter='|')
        expected = ['Date','Symbol','ShortVolume','ShortExemptVolume','TotalVolume','Market']
        if finra_legacy and reader.fieldnames==['Date','Symbol','ShortVolume','TotalVolume','Market']:
            expected=reader.fieldnames
        if reader.fieldnames != expected: raise ValueError('FINRA short-volume schema')
        seen_symbols = {}
        for r in reader:
            if len(r)!=len(expected) or any(v is None for v in r.values()) or r['Date']!=day.replace('-','') or not r['Symbol']:
                raise ValueError('FINRA short-volume date/symbol identity')
            if r['Symbol'] in seen_symbols:
                # Both historical facility layouts can repeat identical records.
                # The trailer above counts physical lines, including repeats.
                if finra_legacy and seen_symbols[r['Symbol']]==r:
                    continue
                raise ValueError('FINRA short-volume duplicate symbol')
            seen_symbols[r['Symbol']] = r if finra_legacy else None
            values = {k:_number(r[k]) for k in expected[2:-1]}
            if (any(v is None or v<0 for v in values.values()) or values['ShortVolume']>values['TotalVolume']
                or 'ShortExemptVolume' in values and values['ShortExemptVolume']>values['ShortVolume']):
                raise ValueError('FINRA short-volume bounds')
            for metric,value in values.items():
                yield row(r['Symbol'],metric,day,value,'shares',dimensions={'facilities':r['Market'],'scope':'FINRA_REPORTED_OFF_EXCHANGE'},raw=r)
    elif kind=='POS_COT':
        reader = csv.DictReader(io.StringIO(_text_archive(body)))
        datekey = ('Report_Date_as_YYYY-MM-DD' if 'Report_Date_as_YYYY-MM-DD' in (reader.fieldnames or [])
                   else 'Report_Date_as_MM_DD_YYYY')
        required = {'Market_and_Exchange_Names',datekey,'CFTC_Contract_Market_Code','Open_Interest_All',
                    'Dealer_Positions_Long_All','Asset_Mgr_Positions_Long_All','Lev_Money_Positions_Short_All'}
        if not required<=set(reader.fieldnames or []): raise ValueError('CFTC TFF schema')
        metrics = [x for x in reader.fieldnames if x=='Open_Interest_All' or re.fullmatch(r'(?:Dealer|Asset_Mgr|Lev_Money|Other_Rept|Tot_Rept|NonRept)_Positions_(?:Long|Short|Spread)_All',x)]
        for r in reader:
            observed = _date(r[datekey])
            if observed[:4]!=entity: raise ValueError('CFTC report year/date')
            # The annual file grows between the original task and a later retry.
            # Only the requested prefix belongs to this task, with actual capture time.
            if observed>day: continue
            for metric in metrics:
                value = _number(r[metric])
                if value is not None and value<0: raise ValueError('Negative CFTC contracts')
                yield row(r['CFTC_Contract_Market_Code'],metric,observed,value,'contracts','weekly',
                          {'report':'TFF_FUTURES_ONLY','market_name':r['Market_and_Exchange_Names']})
    elif kind=='POS_FRENCH':
        text = _text_archive(body); lines = text.splitlines(); header=None; started=False
        for line in lines:
            fields = next(csv.reader([line]))
            if fields and re.fullmatch(r'\d{8}',fields[0].strip()):
                if header is None: raise ValueError('French header missing')
                if len(fields)!=len(header): raise ValueError('French row width')
                started=True
                # Match the project's research floor. The complete original
                # archive remains retained for an explicit earlier reparse.
                if fields[0].strip()<'20100101': continue
                for metric,value in zip(header[1:],fields[1:]):
                    n = _number(value)
                    if n in (-99.99,-999): continue
                    yield row(entity,metric,_date(fields[0]),None if n is None else n/100,'decimal_return',
                              dimensions={'weighting':'VALUE_WEIGHTED' if entity=='INDUSTRY49_DAILY' else 'RESEARCH_FACTOR','vintage':'CURRENT_REVISED'})
            elif started:
                break  # Do not mix equal-weighted, annual or monthly blocks.
            elif len(fields)>1 and not fields[0].strip():
                header = [x.strip() or 'Mom' for x in fields]
        if not started: raise ValueError('French daily block missing')
    elif kind=='POS_OFR':
        value=json.loads(body)
        if set(value)!={entity}: raise ValueError('OFR mnemonic identity')
        item=value[entity]; metadata=item['metadata']
        if metadata.get('mnemonic')!=entity: raise ValueError('OFR metadata identity')
        unit=metadata['unit']['name']; frequency=metadata['schedule']['observation_frequency']
        for series,points in item['timeseries'].items():
            for observed,value in points:
                yield row(entity,series,observed,value,unit,frequency,
                          {'magnitude':metadata['unit'].get('magnitude',0),'vintage':'CURRENT_REVISED'},raw={'metadata':metadata})
    elif kind in ('POS_FINRA_MARGIN','POS_AQR'):
        found=False
        for sheet,rows in _xlsx(body):
            header=None
            for cells in rows:
                if not cells: continue
                if kind=='POS_FINRA_MARGIN' and cells[0]=='Year-Month':
                    if len(cells)!=4 or not all('Balances' in x for x in cells[1:]): raise ValueError('FINRA margin schema')
                    header=cells;continue
                if kind=='POS_AQR' and str(cells[0]).strip().lower() in ('date','dates'):
                    header=cells;continue
                if kind=='POS_AQR' and sheet=='TSMOM Factors' and cells[:6]==['','TSMOM','TSMOM^CM','TSMOM^EQ','TSMOM^FI','TSMOM^FX']:
                    header=cells[:6];continue
                if header is None: continue
                try: observed=_date(cells[0])
                except ValueError: continue
                if len(cells)>len(header): raise ValueError('Research workbook row width')
                for index,cell in enumerate(cells[1:],1):
                    if not header[index].strip(): continue
                    found=True
                    yield row(entity,header[index].strip(),observed,cell,
                              'million_USD' if kind=='POS_FINRA_MARGIN' else 'decimal_return',
                              'monthly',{'sheet':sheet,'vintage':'CURRENT_REVISED'})
        if not found: raise ValueError('Positioning workbook data block missing')
    elif kind=='POS_PUTCALL':
        lines=body.decode('utf-8-sig').splitlines()
        start=next((i for i,line in enumerate(lines) if line.upper().startswith('DATE,')),None)
        if start is None: raise ValueError('Cboe aggregate header missing')
        reader=csv.DictReader(io.StringIO('\n'.join(lines[start:])))
        if not any('RATIO' in x.upper() for x in reader.fieldnames): raise ValueError('Cboe ratio missing')
        for r in reader:
            for metric,value in r.items():
                if metric.upper()=='DATE': continue
                if metric is None: raise ValueError('Cboe aggregate row width')
                yield row(entity,metric.strip(),r[reader.fieldnames[0]],value,
                          'ratio' if 'RATIO' in metric.upper() else 'contracts')
    elif kind=='POS_CBOE_DAILY':
        parser=_DailyCboe();parser.feed(body.decode('utf-8-sig'))
        displayed=f'{int(day[8:10]):02d} {calendar.month_name[int(day[5:7])]} {day[:4]}'
        if parser.selected_date!=displayed or len(parser.tables)<2:
            raise ValueError('Cboe selected date substituted or tables missing')
        found=False
        for cells in parser.tables[0]:
            if len(cells)==2 and cells[0].endswith('PUT/CALL RATIO'):
                found=True
                yield row(cells[0],'put_call_ratio',day,cells[1],'ratio',dimensions={'scope':'CBOE_AGGREGATE'})
        if not found:raise ValueError('Cboe daily ratios missing')
        total=parser.tables[1]
        if total and total[0]==['SUM OF ALL PRODUCTS']:total=total[1:]
        if not total or total[0]!=['Name','Call','Put','Total']:
            raise ValueError('Cboe aggregate volume/OI schema')
        for cells in total[1:]:
            if len(cells)!=4 or cells[0] not in ('VOLUME','OPEN INTEREST'):
                raise ValueError('Cboe aggregate volume/OI row')
            for metric,value in zip(('call','put','total'),cells[1:]):
                yield row('CBOE_ALL_PRODUCTS',cells[0].lower().replace(' ','_')+'_'+metric,
                          day,value,'contracts',dimensions={'scope':'CBOE_AGGREGATE'})
    elif kind.startswith('POS_CRYPTO_'):
        values=json.loads(body)
        if not isinstance(values,list) or len(values)>1000: raise ValueError('Crypto statistics list bound')
        for r in values:
            if r.get('symbol')!=entity: raise ValueError('Crypto contract identity')
            key='fundingTime' if kind=='POS_CRYPTO_FUNDING' else 'timestamp'
            millis=r[key]
            if type(millis) is not int: raise ValueError('Crypto timestamp required')
            stamp=datetime.fromtimestamp(millis/1000,timezone.utc)
            observed=stamp.date().isoformat()
            if kind=='POS_CRYPTO_FUNDING':
                if observed[:7]!=day[:7]: raise ValueError('Funding month mismatch')
                metrics={'fundingRate':'decimal_rate','markPrice':'USDT'}
            else:
                if observed>day or observed<(date.fromisoformat(day)-timedelta(days=31)).isoformat():
                    raise ValueError('Crypto recent observation window')
                metrics=({'sumOpenInterest':'base_asset','sumOpenInterestValue':'USDT'} if kind=='POS_CRYPTO_OI'
                         else {'longShortRatio':'ratio','longAccount':'fraction','shortAccount':'fraction'})
            for metric,unit in metrics.items():
                if metric not in r: raise ValueError('Crypto statistic missing')
                yield row(entity,metric,observed,r[metric],unit,'funding_event' if kind=='POS_CRYPTO_FUNDING' else 'daily',
                          {'venue':'BINANCE','product':'USD_M_FUTURES'},stamp=stamp.isoformat())
    elif kind in ('POS_KRX_FLOW','POS_KRX_SHORT'):
        value=json.loads(body); values=value.get('OutBlock_1') if kind=='POS_KRX_SHORT' else value.get('output')
        if not isinstance(values,list) or not values: raise ValueError('KRX positioning rows missing')
        fields=({'ASK_TRDVOL':'shares','BID_TRDVOL':'shares','NETBID_TRDVOL':'shares',
                 'ASK_TRDVAL':'KRW','BID_TRDVAL':'KRW','NETBID_TRDVAL':'KRW'} if kind=='POS_KRX_FLOW'
                else {'SRTSELL_TRDVOL':'shares','SRTSELL_TRDVAL':'KRW'})
        for r in values:
            symbol=r.get('ISU_SRT_CD')
            if not re.fullmatch(r'[0-9A-Z]{6}',str(symbol)) or not set(fields)<=set(r):
                raise ValueError('KRX positioning identity/schema')
            for metric,unit in fields.items():
                yield row(symbol,metric,day,r[metric],unit,dimensions={'investor':entity,'investor_type':KRX_INVESTORS[entity]} if kind=='POS_KRX_FLOW' else {'market':entity})
    else: raise ValueError('Unsupported positioning parser')


class _DailyCboe(HTMLParser):
    def __init__(self):
        super().__init__();self.tables=[];self.table=None;self.row=None;self.cell=None;self.selected_date=None
    def handle_starttag(self,tag,attrs):
        attrs=dict(attrs)
        if tag=='input' and attrs.get('placeholder')=='yyyy/mm/dd':self.selected_date=attrs.get('value')
        if tag=='table':self.table=[]
        elif tag=='tr' and self.table is not None:self.row=[]
        elif tag in ('td','th') and self.row is not None:self.cell=[]
    def handle_data(self,value):
        if self.cell is not None:self.cell.append(value)
    def handle_endtag(self,tag):
        if tag in ('td','th') and self.cell is not None:
            self.row.append(' '.join(''.join(self.cell).split()));self.cell=None
        elif tag=='tr' and self.row is not None:
            self.table.append(self.row);self.row=None
        elif tag=='table' and self.table is not None:
            self.tables.append(self.table);self.table=None


def validate_response(request, body):
    if request['kind'] in ADDITION_KINDS:
        from .positioning_additions import validate_response as validate_addition
        return validate_addition(request,body)
    count=0; seen=set()
    try:
        for record in records(request,body):
            if record is None: continue
            key=tuple(record[x] for x in ('instrument','metric','observation_date','observation_time','dimensions'))
            if key in seen: raise ValueError('Duplicate positioning source observation')
            seen.add(key);count+=1
            if count>3000000: raise ValueError('Positioning observation count bound')
    except (zipfile.BadZipFile,ET.ParseError,IndexError,AttributeError,csv.Error,RuntimeError) as exc:
        raise ValueError('Invalid positioning container/schema') from exc
    if not count:
        from .positioning_extensions import empty_success
        if not empty_success(request,body):raise ValueError('Empty positioning response')


def normalize(source, body):
    if source.get('storage_policy')=='FINRA_VOLUME_WIDE_V1':
        from .positioning_additions import normalize_short_volume
        return normalize_short_volume(source,body)
    if source['task']['kind'] in ADDITION_KINDS:
        from .positioning_additions import normalize as normalize_addition
        from .config import ROOT
        return normalize_addition(source,body,root=ROOT)
    request=source['task']; captured=source['retrieved_at']; sid=source['source_id']
    from .positioning_extensions import PARSER_REVISION as extension_revision
    revision=source.get('parser_revision',extension_revision) if request['kind'] in EXTENSION_KINDS else POLICY
    result=[];previous=set();dates=set()
    if source.get('comparison_source'):
        from pathlib import Path
        from .config import ROOT
        from .positioning_extensions import semantic
        comp=source['comparison_source'];root=Path(ROOT).resolve();path=(root/comp['path']).resolve()
        if not path.is_relative_to(root):raise ValueError('Comparison input outside project')
        raw=path.read_bytes()
        if hashlib.sha256(raw).hexdigest()!=comp['source_id']:raise ValueError('Comparison source changed')
        # A parser upgrade can add fields absent from the previously published
        # rows. Rebaseline once instead of suppressing these new observations.
        if comp.get('parser_revision')==revision:
            previous={semantic(r) for r in records(comp['task'],raw) if r is not None}
    for record in records(request,body):
        if record is None: continue
        if request['kind']=='POS_KIS_ETF_SNAPSHOT':
            # This endpoint has no date parameter. Queue dates can be stale
            # when a request is retried, so date the observation by capture.
            record['observation_date']=captured[:10]
            record['observation_time']=captured
        dates.add(record['observation_date'])
        if source.get('scope_start') and record['observation_date']<source['scope_start']:continue
        if previous:
            from .positioning_extensions import semantic
            if semantic(record) in previous:continue
        if record['observation_date']>captured[:10]:raise ValueError('Observation after retrieval')
        if record['observation_time'] and datetime.fromisoformat(record['observation_time'])>datetime.fromisoformat(captured):
            raise ValueError('Event after retrieval')
        key=[revision,sid,request['kind'],request['entity'],captured,
             *[record[x] for x in ('instrument','metric','observation_date','observation_time','dimensions')]]
        market=record.pop('_market',None)
        result.append(dict(record,observation_id=hashlib.sha256(_canonical(key).encode()).hexdigest(),
                           source_id=sid,dataset=request['kind'],
                           market=market or ('kr' if request['kind'].startswith('POS_KRX') else 'crypto' if request['kind'].startswith('POS_CRYPTO') else 'global' if request['kind'] in ('POS_AQR','POS_COT') else 'us'),
                           available_at=captured,availability_basis='CAPTURED_AT_NOT_HISTORICAL_RELEASE',
                           retrieved_at=captured,parser_revision=revision))
    output={TABLE:result} if result else {}
    if request['kind'] in EXTENSION_KINDS or source.get('emit_coverage') or request['kind']=='POS_FINRA_VOLUME' and not dates:
        status='OBSERVED_RANGE_CALENDAR_UNVERIFIED' if dates else 'HISTORY_LIMIT_UNKNOWN'
        requested_start=None
        if request['kind'] in ('POS_KIS_SHORT','POS_KIS_ETF_NAV'):requested_start=_date(request['params']['FID_INPUT_DATE_1'])
        elif request['kind']=='POS_OCC_OI':requested_start=request['requested_date'][:7]+'-01'
        elif request['kind'] in ('POS_FINRA_FACILITY','POS_FINRA_VOLUME'):requested_start=request['requested_date']
        coverage=dict(observation_id=hashlib.sha256(_canonical([revision,sid,request,captured,'coverage']).encode()).hexdigest(),
            source_id=sid,dataset=request['kind'],instrument=request['entity'],requested_start=requested_start,target_start=source.get('scope_start'),
            requested_end=request['requested_date'],first_returned=min(dates) if dates else None,last_returned=max(dates) if dates else None,
            status=status,expected_basis='RETURNED_DATES_NOT_COMPLETE_LISTING_CERTIFICATE',retrieved_at=captured,
            availability_basis='CAPTURED_AT_NOT_HISTORICAL_RELEASE',parser_revision=revision,
            returned_sessions=len(dates),added_observations=len(result))
        if request['kind']=='POS_FINRA_FACILITY':
            from .positioning_extensions import facility_coverage
            coverage.update(facility_coverage(request,body))
        output[COVERAGE]=[coverage]
    return output
