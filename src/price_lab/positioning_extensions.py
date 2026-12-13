"""Fixed source contracts and streaming parsers for positioning extensions.

No credentials, database or order APIs. Keep source observations unadjusted.
"""
import calendar
import csv
import hashlib
from datetime import date,datetime,timedelta
from html import unescape
import io
import json
import re
import xml.etree.ElementTree as ET

KINDS=frozenset(('POS_KIS_FLOW','POS_KIS_SHORT','POS_KIS_ETF_NAV','POS_KIS_ETF_SNAPSHOT','POS_ETF_NAV','POS_FINRA_FACILITY','POS_OCC_OI'))
PARSER_REVISION='positioning-extensions-v3'
# Reviewed FINRA originals only. A corrected file must pass the ordinary parser.
# The count includes unidentified data rows, never a header or a trailer.
REVIEWED_FACILITY_FILES={
    ('FNSQ','2010-11-22'):('464496f6003e9d4dbd554c47d04385a75f4034c333900dccb3a39d7ca47976cb','headerless',6374),
    ('FNYX','2010-12-13'):('e88319a6cd925683115339572b871d39642e62d4d18276d4ac3885b6fab0d7ea','double_trailer',3457),
    ('FNYX','2013-07-26'):('9fa3ad5ac781de1888930b0cf77c265e92bba905c88c5d701b562dc75628b671','blank_symbol',4263),
}


def reviewed_facility(request,body):
    if request['kind']!='POS_FINRA_FACILITY':return None
    entry=REVIEWED_FACILITY_FILES.get((request['entity'],request['requested_date']))
    if not entry or hashlib.sha256(body).hexdigest()!=entry[0]:return None
    return entry[1:]


def facility_coverage(request,body):
    review=reviewed_facility(request,body)
    if not review:return {}
    layout,count=review
    if layout=='headerless':
        return dict(status='PARTIAL_SOURCE_COUNT_MISMATCH',
                    expected_basis=f'FINRA_HEADERLESS_SOURCE_COUNT_MISMATCH_ROWS_{count}_TRAILER_{count-1}')
    if layout=='double_trailer':
        return dict(status='OBSERVED_REPORT_NOT_ALL_EXCHANGE_VOLUME',
                    expected_basis=f'FINRA_INNER_TRAILER_VERIFIED_{count}_OUTER_COUNTS_INNER_{count+1}')
    return dict(status='PARTIAL_MISSING_SYMBOL',
                expected_basis=f'FINRA_TRAILER_VERIFIED_{count}_MISSING_SYMBOL_1_RETAINED_IN_RAW')


def reviewed_facility_lines(request,body):
    """Recover only identifiable records. Preserve reported bytes and mark nonstandard coverage."""
    review=reviewed_facility(request,body)
    if not review:return None
    layout,count=review
    lines=body.decode('ascii').splitlines()
    header='Date|Symbol|ShortVolume|TotalVolume|Market'
    if layout=='headerless':
        if lines[-1]!=str(count-1):raise ValueError('Unexpected FINRA headerless trailer')
        data=lines[:-1]
    elif layout=='double_trailer':
        lines=[line for line in lines if line]
        if lines[0]!=header or lines[-2:]!=[str(count),str(count+1)]:
            raise ValueError('Unexpected FINRA nested trailers')
        data=lines[1:-2]
    elif layout=='blank_symbol':
        header='Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market'
        if lines[0]!=header or lines[-1]!=str(count) or lines[-2]!='20130726||1500|0|2600|N':
            raise ValueError('Unexpected FINRA unidentified record')
        data=lines[1:-2]
        count-=1
    else:raise ValueError('Unknown FINRA recovery layout')
    market={'FNSQ':'Q','FNYX':'N'}[request['entity']]
    if (len(data)!=count or any(not row.endswith('|'+market) for row in data)
            or len({row.split('|')[1] for row in data})!=count):
        raise ValueError('FINRA reviewed facility rows changed')
    return [header,*data]


HISTORY_KINDS=frozenset(('POS_KIS_FLOW','POS_KIS_SHORT','POS_KIS_ETF_NAV'))
LOCAL_KINDS=HISTORY_KINDS|{'POS_KIS_ETF_SNAPSHOT'}
KODEX={'069500':('KODEX200','2002-10-14'),'229200':('KODEX150','2015-10-01')}
FUNDS={'IVV':(239726,'us-ishares','en_US'),'IWB':(239707,'us-ishares','en_US'),
       'IWM':(239710,'us-ishares','en_US'),'IWV':(239714,'us-ishares','en_US'),
       'CNDX':(253741,'uk','en_GB')}
FLOW_FIELDS={'prsn_ntby_qty':'individual_net_buy_shares','frgn_ntby_qty':'foreign_net_buy_shares',
             'orgn_ntby_qty':'institution_net_buy_shares'}
FLOW_GROSS={'prsn_shnu_vol':'individual_buy_shares','prsn_seln_vol':'individual_sell_shares',
            'frgn_shnu_vol':'foreign_buy_shares','frgn_seln_vol':'foreign_sell_shares',
            'orgn_shnu_vol':'institution_buy_shares','orgn_seln_vol':'institution_sell_shares'}
SHORT_FIELDS={'ssts_cntg_qty':('short_sale_volume','shares'),
              'ssts_tr_pbmn':('short_sale_turnover','source_KIS_turnover_unit')}


def _nav_padding(row):
    if row=={}:return True
    if not isinstance(row,dict) or row.get('stck_bsop_date') not in ('0','00000000',''):return False
    for key,value in row.items():
        if key.endswith('_sign'):
            if value not in ('','3'):return False
        elif value!='':
            try:
                if isinstance(value,bool) or float(value)!=0:return False
            except (ValueError,TypeError):return False
    return True


def task(kind,entity,day,page=0):
    if kind not in KINDS or page not in ((0,1) if kind=='POS_ETF_NAV' and entity=='CNDX' else (0,)):
        raise ValueError('Extension task contract')
    d=date.fromisoformat(day);params={};method='GET'
    if kind in LOCAL_KINDS:
        if not re.fullmatch(r'[0-9A-Z]{6}',entity):raise ValueError('KIS source security code required')
        params=dict(FID_COND_MRKT_DIV_CODE='J',FID_INPUT_ISCD=entity)
        if kind in ('POS_KIS_ETF_NAV','POS_KIS_ETF_SNAPSHOT'):
            if entity not in KODEX:raise ValueError('Configured KODEX source code required')
            base='https://openapi.koreainvestment.com:9443/uapi/etfetn/v1/quotations/'
            url=base+('nav-comparison-daily-trend' if kind=='POS_KIS_ETF_NAV' else 'inquire-price')
            if kind=='POS_KIS_ETF_NAV':params.update(FID_INPUT_DATE_1=(d-timedelta(days=140)).strftime('%Y%m%d'),FID_INPUT_DATE_2=d.strftime('%Y%m%d'))
        elif kind=='POS_KIS_FLOW':
            url='https://openapi.koreainvestment.com:9443/uapi/domestic-stock/v1/quotations/investor-trade-by-stock-daily'
            params.update(FID_INPUT_DATE_1=day.replace('-',''),FID_ORG_ADJ_PRC='',FID_ETC_CLS_CODE='')
        else:
            url='https://openapi.koreainvestment.com:9443/uapi/domestic-stock/v1/quotations/daily-short-sale'
            params.update(FID_INPUT_DATE_1=(d-timedelta(days=120)).strftime('%Y%m%d'),FID_INPUT_DATE_2=d.strftime('%Y%m%d'))
    elif kind=='POS_ETF_NAV':
        pid,site,locale=FUNDS[entity]
        url='https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v1/get-fund-document'
        params=dict(appType='PRODUCT_PAGE',appSubType='ISHARES',targetSite=site,locale=locale,
                    portfolioId=pid,component='fundDownload',userType='individual')
        if page==1:
            url=url.replace('blk-one01-product-data','uk-retail01-product-data')
            params.update(targetSite='ishares-uk',component='fundDownloadV2')
    elif kind=='POS_FINRA_FACILITY':
        if entity not in ('FNSQ','FNYX','FNRA'):raise ValueError('Fixed FINRA facility required')
        url='https://cdn.finra.org/equity/regsho/daily/'+entity+'shvol'+day.replace('-','')+'.txt'
    else:
        if entity!='AGGREGATE':raise ValueError('OCC aggregate scope required')
        url='https://marketdata.theocc.com/daily-open-interest'
        params=dict(reportDate=d.strftime('%m/%d/%Y'),action='download',format='csv')
    return dict(source='market_reference',kind=kind,entity=entity,requested_date=day,page=page,method=method,url=url,params=params)


def _rows(body):
    """Stream SpreadsheetML rows, retaining sparse indexes, and no DTD/entity."""
    if len(body)>28*1024**2 or b'\x00' in body or re.search(br'<!\s*(?:DOCTYPE|ENTITY)',body,re.I):
        raise ValueError('Unsafe ETF workbook')
    # The issuer emits bare ampersands inside HRef. Repair only the in-memory
    # parser input; the acquired bytes and their hash are retained unchanged.
    raw=re.sub(br'&(?!#\d+;|#x[0-9a-fA-F]+;|amp;|lt;|gt;|quot;|apos;)',b'&amp;',body)
    ns='{urn:schemas-microsoft-com:office:spreadsheet}';sheet=None
    try:
        for event,node in ET.iterparse(io.BytesIO(raw),events=('start','end')):
            if event=='start' and node.tag==ns+'Worksheet':sheet=node.get(ns+'Name')
            if event=='end' and node.tag==ns+'Row':
                cells=[]
                for c in node:
                    index=int(c.get(ns+'Index',len(cells)+1))
                    if index<1 or index>256:raise ValueError('ETF sparse column bound')
                    while len(cells)<index-1:cells.append('')
                    data=c.find(ns+'Data');cells.append(''.join(data.itertext()).strip() if data is not None else '')
                yield sheet,cells
                node.clear()
    except ET.ParseError as e:raise ValueError('ETF SpreadsheetML parse failure') from e


def records(request,body):
    from .positioning_sources import _number,_date,_canonical
    kind,entity=request['kind'],request['entity'];day=request['requested_date']
    def record(metric,observed,value,unit,dimensions,market='kr',instrument=entity,frequency='daily'):
        value=_number(value)
        if value is None:return None
        return dict(instrument=instrument,metric=metric,observation_date=observed,observation_time=None,
                    value=value,unit=unit,frequency=frequency,dimensions=_canonical(dimensions),
                    payload='{}',_market=market)
    if kind in ('POS_KIS_ETF_NAV','POS_KIS_ETF_SNAPSHOT'):
        data=json.loads(body);output=data.get('output')
        if data.get('rt_cd')!='0':raise ValueError('Successful KIS ETF response required')
        if kind=='POS_KIS_ETF_SNAPSHOT':
            if not isinstance(output,dict) or 'lstn_stcn' not in output:raise ValueError('KIS ETF total listed shares missing')
            r=record('shares_outstanding_snapshot',day,output['lstn_stcn'],'fund_shares',
                dict(provider='KIS',source_code=entity,scope='UNDATED_SOURCE_CAPTURE_SNAPSHOT'),instrument='ETF_'+KODEX[entity][0])
            if r is None or r['value']<=0:raise ValueError('Invalid listed fund shares')
            yield r;return
        if not isinstance(output,list):raise ValueError('Dated KIS NAV list required')
        seen=set();start=date.fromisoformat(day)-timedelta(days=140)
        for raw in output:
            if _nav_padding(raw):continue
            observed=_date(raw['stck_bsop_date'])
            if not start.isoformat()<=observed<=day or observed in seen:raise ValueError('KIS NAV date substitution/duplicate')
            seen.add(observed)
            r=record('nav_per_share',observed,raw['nav'],'KRW_PER_FUND_SHARE',
                dict(provider='KIS',venue='KRX',source_code=entity,scope='SOURCE_CODE_UNRESOLVED'),instrument='ETF_'+KODEX[entity][0])
            if r is None or r['value']<=0:raise ValueError('Invalid KIS NAV')
            yield r
    elif kind in LOCAL_KINDS:
        data=json.loads(body)
        if data.get('rt_cd')!='0' or not isinstance(data.get('output2'),list):raise ValueError('KIS successful dated output required')
        seen=set()
        for raw in data['output2']:
            if raw=={}:continue  # KIS pads fixed-size arrays with empty objects.
            observed=_date(raw['stck_bsop_date'])
            if observed>day or observed in seen:raise ValueError('KIS date substitution or duplicate')
            seen.add(observed)
            if kind=='POS_KIS_SHORT' and observed<date.fromisoformat(day).strftime('%Y-%m-%d'):
                if observed<(date.fromisoformat(day)-timedelta(days=120)).isoformat():raise ValueError('KIS short range substituted')
            fields={k:(v,'shares') for k,v in FLOW_FIELDS.items()} if kind=='POS_KIS_FLOW' else SHORT_FIELDS
            for key,(metric,unit) in fields.items():
                if key not in raw:raise ValueError('KIS required flow/short field missing')
                r=record(metric,observed,raw[key],unit,dict(venue='KRX',provider='KIS',scope='SOURCE_CODE_UNRESOLVED'))
                if r is not None and kind=='POS_KIS_SHORT' and r['value']<0:raise ValueError('Negative short quantity/amount')
                yield r
            if kind=='POS_KIS_FLOW':
                for key,metric in FLOW_GROSS.items():
                    if key not in raw:continue  # Absent source fields remain absent.
                    r=record(metric,observed,raw[key],'shares',dict(venue='KRX',provider='KIS',scope='SOURCE_CODE_UNRESOLVED'))
                    if r is not None and r['value']<0:raise ValueError('Negative gross investor shares')
                    yield r
    elif kind=='POS_ETF_NAV':
        header=None;found=False;previous=None;uk=entity=='CNDX' and request['page']==1
        for sheet,cells in _rows(body):
            if sheet!=('Historical NAVs' if uk else 'Historical'):continue
            if uk and cells==['','','','','Historical NAVs']:
                header=cells;continue
            if cells[:4]==['As Of','NAV per Share','Ex-Dividends','Shares Outstanding']:
                header=cells;continue
            if header is None or not cells or not cells[0]:continue
            if uk and found and len(cells)==1 and cells[0].startswith('The figures shown relate to past performance.'):
                break
            if len(cells)<4:raise ValueError('ETF historical row width')
            label=cells[0].replace('/Sept/','/Sep/') if uk else cells[0]
            try:observed=datetime.strptime(label,'%d/%b/%Y' if uk else '%b %d, %Y').date().isoformat()
            except ValueError:
                try:observed=_date(cells[0])
                except ValueError:raise ValueError('ETF historical date schema') from None
            if previous and observed>=previous:raise ValueError('ETF historical order/duplicate')
            previous=observed;found=True
            columns=((1,'nav_per_share','source_NAV_currency'),) if uk else ((1,'nav_per_share','source_NAV_currency'),(3,'shares_outstanding','fund_shares'))
            for index,metric,unit in columns:
                r=record(metric,observed,cells[index],unit,dict(provider='ISHARES',portfolio_id=FUNDS[entity][0],
                         currency_status='SOURCE_CURRENCY_UNVERIFIED'),market='global' if entity=='CNDX' else 'us',instrument='ETF_'+entity)
                if r is not None and (r['value']<0 or metric=='nav_per_share' and r['value']==0):raise ValueError('Invalid ETF NAV/shares')
                yield r
        if not found:raise ValueError('ETF historical sheet missing')
    elif kind=='POS_FINRA_FACILITY':
        from .positioning_sources import records as base_records
        for r in base_records(request,body,finra_legacy=True):
            if r is not None:
                dims=json.loads(r['dimensions']);dims.update(facility_file=entity,scope='SINGLE_FINRA_FACILITY_NOT_CONSOLIDATED')
                r['dimensions']=_canonical(dims);r['_market']='us'
            yield r
    elif kind=='POS_OCC_OI':
        lines=body.decode('utf-8-sig').splitlines()
        if not lines or lines[0]!='Daily Open Interest - '+date.fromisoformat(day).strftime('%B %Y'):raise ValueError('OCC OI report month required')
        rows=list(csv.reader(lines[1:]))
        if (len(rows)<2 or rows[0]!=['Date','Equity','','','Index/Other','','','Debt','','','Futures','OCC Total']
            or rows[1]!=['','Calls','Puts','Total','Calls','Puts','Total','Calls','Puts','Total','Total','']):raise ValueError('OCC OI header')
        for cells in rows[2:]:
            if not cells or not cells[0].strip():continue
            observed=_date(cells[0])
            if observed[:7]!=day[:7]:raise ValueError('OCC OI report month substitution')
            if observed>day:continue
            if len(cells)==13 and cells[-1]=='':cells=cells[:-1]
            if len(cells)!=12:raise ValueError('OCC aggregate row width')
            for i,metric in enumerate(('equity_call_oi','equity_put_oi','equity_total_oi','index_call_oi',
                    'index_put_oi','index_total_oi','debt_call_oi','debt_put_oi','debt_total_oi','futures_oi','occ_total_oi'),1):
                yield record(metric,observed,cells[i],'contracts',dict(scope='OCC_MARKET_AGGREGATE'),market='us')


def empty_success(request,body):
    if request['kind'] in ('POS_FINRA_VOLUME','POS_FINRA_FACILITY','POS_OCC_OI'):
        from .positioning_sources import records as base_records
        return not any(r is not None for r in base_records(request,body))
    if request['kind'] not in HISTORY_KINDS:return False
    value=json.loads(body)
    rows=value.get('output' if request['kind']=='POS_KIS_ETF_NAV' else 'output2')
    return value.get('rt_cd')=='0' and isinstance(rows,list) and all(_nav_padding(r) if request['kind']=='POS_KIS_ETF_NAV' else r=={} for r in rows)


def semantic(record):
    return tuple(record.get(x) for x in ('instrument','metric','observation_date','observation_time','dimensions','unit','value'))


def planned(config,state,through,lane='all'):
    """Admit bounded frontier work; never enumerate all symbol x dates."""
    from .market_reference_sources import digest
    from .positioning_sources import us_open_day
    cursor=state['cursors'].setdefault('extensions',{});checked=state['checked'];out=[]
    if not cursor.get('empty_window_paging_v1'):
        for kind in ('POS_KIS_FLOW','POS_KIS_SHORT'):
            for entry in cursor.get(kind,{}).values():
                if entry.get('stop')=='HISTORY_LIMIT_UNKNOWN':
                    entry.pop('stop',None);entry['before']=entry.get('empty_anchor',through)
        cursor['empty_window_paging_v1']=True
    pending={digest(t) for t in state['pending']}
    def add(t):
        key=digest(t)
        if key in checked or key in pending:return False
        out.append(t)
        return True
    if lane!='history':
        for fund in config.get('etfs',[]):add(task('POS_ETF_NAV',fund,through,1 if fund=='CNDX' else 0))
        add(task('POS_OCC_OI','AGGREGATE',through))
        for code in config.get('kis_etfs',[]):add(task('POS_KIS_ETF_SNAPSHOT',code,(date.fromisoformat(through)+timedelta(days=1)).isoformat()))
    if lane!='latest':
        # Known pre-CNMS facility scope; never sum missing facilities as zero.
        for facility in config.get('finra_facilities',[]):
            waiting = [t for t in state['pending'] if t['kind']=='POS_FINRA_FACILITY' and t['entity']==facility]
            # A malformed day's retained report can retry independently of the next day.
            # Keep at most eight unresolved days per facility, including new work.
            if len(waiting)>=8 or any(checked.get(digest(t),{}).get('status')!='RESPONSE_CONTRACT' for t in waiting):
                continue
            key='finra_'+facility;d=date.fromisoformat(cursor.get(key,config.get('finra_facility_start','2016-01-04')))
            limit=min(date.fromisoformat(through),date(2018,7,31))
            for _ in range(1000):
                if d>limit:break
                t=task('POS_FINRA_FACILITY',facility,d.isoformat())
                if us_open_day(d) and digest(t) not in checked:break
                d+=timedelta(days=1)
            cursor[key]=d.isoformat()
            if d<=limit:add(t)
        d=date.fromisoformat(cursor.get('occ_month',through))
        for _ in range(240):
            if d<date.fromisoformat(config.get('start','2010-01-01')):break
            t=task('POS_OCC_OI','AGGREGATE',d.isoformat())
            if digest(t) not in checked:break
            d=d.replace(day=1)-timedelta(days=1)
        cursor['occ_month']=d.isoformat()
        if d>=date.fromisoformat(config.get('start','2010-01-01')) and not any(t['kind']=='POS_OCC_OI' for t in state['pending']):add(t)
    symbols=config.get('symbols',[]);symbol_set=set(symbols);floor=config.get('start','2010-01-01')
    # Fair source/symbol frontier: a small group is filled back to its floor
    # while newest observations are independently due once per symbol/day.
    for kind in sorted(HISTORY_KINDS):
        if kind=='POS_KIS_ETF_NAV':symbols=config.get('kis_etfs',[]);symbol_set=set(symbols)
        else:symbols=config.get('symbols',[]);symbol_set=set(symbols)
        series=cursor.setdefault(kind,{})
        admitted=0
        outstanding=sum(t['kind']==kind and t['entity'] in symbol_set and
                        (lane!='latest' or t['requested_date']==through) for t in state['pending'])
        budget=min(8,max(0,16-outstanding))
        if not budget:continue
        position=cursor.get(kind+'_position',0)%max(1,len(symbols))
        for offset in range(len(symbols)):
            symbol=symbols[(position+offset)%len(symbols)]
            entry=series.get(symbol,{})
            if lane!='history' and entry.get('latest_day','')<through:
                admitted+=add(task(kind,symbol,through))
            elif lane!='latest' and not entry.get('stop'):
                anchor=entry.get('before',through)
                if anchor>=floor:admitted+=add(task(kind,symbol,anchor))
            if admitted>=budget:break
        cursor[kind+'_position']=(position+max(1,admitted))%max(1,len(symbols))
    return out


def advance(state,request,body,through,config):
    if request['kind'] not in HISTORY_KINDS:return
    cursor=state['cursors'].setdefault('extensions',{}).setdefault(request['kind'],{})
    entry=cursor.setdefault(request['entity'],{})
    rows=[r for r in json.loads(body)['output' if request['kind']=='POS_KIS_ETF_NAV' else 'output2'] if not (_nav_padding(r) if request['kind']=='POS_KIS_ETF_NAV' else r=={})];day=request['requested_date']
    if day==through:entry['latest_day']=max(through,entry.get('latest_day',''))
    if not rows:
        entry['empty_windows']=entry.get('empty_windows',0)+1
        entry['empty_anchor']=day
        step=140 if request['kind']=='POS_KIS_ETF_NAV' else 120 if request['kind']=='POS_KIS_SHORT' else 28
        before=(date.fromisoformat(day)-timedelta(days=step)).isoformat()
        entry['before']=min(entry.get('before',before),before)
        floor=config.get('start','2010-01-01')
        if request['kind']=='POS_KIS_ETF_NAV':floor=max(floor,KODEX[request['entity']][1])
        if before<floor:
            entry['stop']='REQUEST_BOUND_REACHED_WITH_EMPTY_WINDOWS' if entry.get('first_returned') else 'SOURCE_RETURNED_NO_ROWS_IN_REQUESTED_WINDOWS'
        return
    oldest=min(datetime.strptime(r['stck_bsop_date'],'%Y%m%d').date() for r in rows)
    before=(oldest-timedelta(days=1)).isoformat()
    entry['first_returned']=min(entry.get('first_returned',oldest.isoformat()),oldest.isoformat())
    entry['last_returned']=max(entry.get('last_returned',day),max(r['stck_bsop_date'][:4]+'-'+r['stck_bsop_date'][4:6]+'-'+r['stck_bsop_date'][6:] for r in rows))
    entry['before']=min(entry.get('before',before),before)
    floor=config.get('start','2010-01-01')
    if request['kind']=='POS_KIS_ETF_NAV':floor=max(floor,KODEX[request['entity']][1])
    if before<floor:entry['stop']='REQUEST_BOUND_REACHED_CALENDAR_UNVERIFIED'
