from datetime import datetime, timezone
import hashlib
import io
import json
import zipfile

import pytest
from price_lab import positioning_sources as p, market_reference_sources as s

NOW = datetime(2026,12,8,tzinfo=timezone.utc)


def zipped(text):
    output=io.BytesIO()
    with zipfile.ZipFile(output,'w',zipfile.ZIP_DEFLATED) as z:z.writestr('data.csv',text)
    return output.getvalue()


def normalized(t,body,clock=NOW.isoformat()):
    s.validate_response(t,body)
    return p.normalize(dict(task=t,source_id=hashlib.sha256(body).hexdigest(),retrieved_at=clock),body)[p.TABLE]


def test_fixed_tasks_reject_endpoint_and_parameter_tampering():
    t=s.task('POS_FRED','DGS10','2026-12-07')
    assert t['params']['coed']=='2026-12-07'
    for changed in (dict(t,url='https://example.com'),dict(t,params={'id':'SECRET'})):
        with pytest.raises(ValueError):s.validate_response(changed,b'observation_date,DGS10\n2026-12-04,3\n')
    for args in [('POS_FRED','SPY','2026-12-07'),('POS_COT','2030','2026-12-07'),
                 ('POS_CRYPTO_OI','BTC/USD','2026-12-07'),('POS_CRYPTO_FUNDING','BTCUSDT','2026-12-07')]:
        with pytest.raises(ValueError):s.task(*args)


def test_fred_preserves_missing_and_negative_values_without_historical_lookahead():
    t=s.task('POS_FRED','T10Y2Y','2026-12-07')
    body=b'observation_date,T10Y2Y\n2020-01-02,-0.5\n2020-01-03,.\n2020-01-06,0\n'
    rows=normalized(t,body)
    assert [r['value'] for r in rows]==[-.5,0.]
    assert all(r['available_at']==NOW.isoformat() and r['observation_date']<'2026' for r in rows)
    assert all(r['availability_basis']=='CAPTURED_AT_NOT_HISTORICAL_RELEASE' for r in rows)
    with pytest.raises(ValueError):normalized(t,b'observation_date,T10Y2Y\n2026-12-09,1\n')
    with pytest.raises(ValueError):normalized(t,b'observation_date,T10Y2Y\n2020-01-01,NaN\n')


def test_finra_fractional_shares_facility_scope_and_short_stock_not_inferred():
    t=s.task('POS_FINRA_VOLUME','CNMS','2026-12-04')
    header=b'Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market\n'
    rows=normalized(t,header+b'20261204|ABC|10.25|1|20.5|B,Q,N\n1\n')
    assert {r['metric']:r['value'] for r in rows}=={'ShortVolume':10.25,'ShortExemptVolume':1.,'TotalVolume':20.5}
    assert all(json.loads(r['dimensions'])['scope']=='FINRA_REPORTED_OFF_EXCHANGE' for r in rows)
    assert not any('interest' in r['metric'].lower() for r in rows)
    for suffix in (b'20261203|ABC|10|1|20|B\n', b'20261204|ABC|30|1|20|B\n'):
        with pytest.raises(ValueError):normalized(t,header+suffix+b'1\n')
    with pytest.raises(ValueError):normalized(t,header+b'20261204|ABC|10|1|20|B\n'*2+b'2\n')
    with pytest.raises(ValueError,match='incomplete'):
        normalized(t,header+b'20261204|ABC|10|1|20|B\n2\n')


def test_french_only_value_weighted_daily_and_missing_sentinels():
    body=zipped('Current revised CRSP\nAverage Value Weighted Returns -- Daily\n,Agric,Food\n'
                '20100104,1.00,-99.99\n20100105,-2.00,0.00\n\n'
                'Average Equal Weighted Returns -- Daily\n,Agric,Food\n20100104,99,99\n')
    rows=normalized(s.task('POS_FRENCH','INDUSTRY49_DAILY','2026-12-01'),body)
    assert [r['value'] for r in rows]==[.01,-.02,0.]
    assert {r['unit'] for r in rows}=={'decimal_return'}
    assert len(rows)==3


def test_cot_contracts_keep_report_date_separate_from_capture():
    fields=['Market_and_Exchange_Names','Report_Date_as_YYYY-MM-DD','CFTC_Contract_Market_Code',
            'Open_Interest_All','Dealer_Positions_Long_All','Asset_Mgr_Positions_Long_All','Lev_Money_Positions_Short_All']
    body=zipped(','.join(fields)+'\nE-MINI S&P 500,2025-12-30,13874A,100,20,30,40\n')
    rows=normalized(s.task('POS_COT','2025','2025-12-31'),body)
    assert len(rows)==4 and {r['unit'] for r in rows}=={'contracts'}
    assert rows[0]['observation_date']=='2025-12-30'
    assert rows[0]['available_at']==NOW.isoformat()
    with pytest.raises(ValueError):normalized(s.task('POS_COT','2024','2024-12-31'),body)
    retry=s.task('POS_COT','2025','2025-12-23')
    growing=zipped(','.join(fields)+'\nE-MINI,2025-12-30,13874A,100,20,30,40\nE-MINI,2025-12-23,13874A,90,20,30,40\n')
    s.validate_response(retry,growing)
    before=normalized(retry,growing)
    assert len(before)==4 and all(r['observation_date']=='2025-12-23' and r['available_at']==NOW.isoformat() for r in before)
    with pytest.raises(ValueError,match='Empty'):s.validate_response(retry,body)
    legacy=zipped(','.join(fields).replace('Report_Date_as_YYYY-MM-DD','Report_Date_as_MM_DD_YYYY')+
                  '\nE-MINI S&P 500,12/28/2010,13874A,100,20,30,40\n')
    assert normalized(s.task('POS_COT','2010','2010-12-31'),legacy)[0]['observation_date']=='2010-12-28'


def test_ofr_suppressed_nulls_are_not_zero_and_metadata_unit_is_retained():
    entity=p.OFR[0]
    body=json.dumps({entity:dict(metadata=dict(mnemonic=entity,unit=dict(name='U.S. dollars',magnitude=0),
        schedule=dict(observation_frequency='Quarterly')),timeseries={'aggregation':[['2020-03-31',None],['2020-06-30',42]]})}).encode()
    rows=normalized(s.task('POS_OFR',entity,'2026-12-01'),body)
    assert len(rows)==1 and rows[0]['value']==42 and rows[0]['unit']=='U.S. dollars'


def test_crypto_month_windows_and_recent_series_contracts():
    t=s.task('POS_CRYPTO_FUNDING','BTCUSDT','2026-11-01')
    stamp=int(datetime(2026,11,1,tzinfo=timezone.utc).timestamp()*1000)
    assert t['params']['startTime']==stamp and t['params']['endTime']<stamp+31*86400000
    body=json.dumps([dict(symbol='BTCUSDT',fundingTime=stamp,fundingRate='-0.0001',markPrice='80000')]).encode()
    rows=normalized(t,body)
    assert rows[0]['value']==-.0001 and rows[0]['frequency']=='funding_event'
    with pytest.raises(ValueError):normalized(s.task('POS_CRYPTO_FUNDING','ETHUSDT','2026-11-01'),body)
    with pytest.raises(ValueError):normalized(s.task('POS_CRYPTO_FUNDING','BTCUSDT','2026-12-01'),body)


def test_planner_opt_in_resumes_history_without_losing_queued_work():
    from price_lab.market_reference_pipeline import initial_state
    state=initial_state('2026-12-07');b={'through':'2026-12-07'}
    assert p.planned(b,state,NOW)==[]
    b['positioning_enabled']=True
    tasks=p.planned(b,state,NOW)
    assert len(tasks)<100 and len({s.digest(t) for t in tasks})==len(tasks)
    assert not any(t['kind'] in p.REFERENCE_KINDS for t in tasks)
    current=[t for t in tasks if t['kind']=='POS_COT' and t['entity']=='2026'][0]
    assert current['requested_date']=='2026-12-07'
    old=s.task('POS_FINRA_VOLUME','CNMS','2018-08-01')
    state['pending']=[old]
    again=p.planned(b,state,NOW)
    assert old not in again and state['cursors']['positioning']['finra_day']=='2018-08-01'
    state['pending']=[];state['checked'][s.digest(old)]={'status':'COLLECTED','checked_at':NOW.isoformat()}
    assert s.task('POS_FINRA_VOLUME','CNMS','2018-08-02') in p.planned(b,state,NOW)
    state['cursors']['positioning']['finra_day']='2016-01-04'
    assert not any(t['kind']=='POS_FINRA_VOLUME' and t['requested_date']<'2018-08-01' for t in p.planned(b,state,NOW))


def test_revisions_and_retrievals_are_immutable_distinct_observations():
    t=s.task('POS_FRED','DGS10','2026-12-07');body=b'observation_date,DGS10\n2020-01-02,3\n'
    first=normalized(t,body);second=normalized(t,body,'2026-12-09T00:00:00+00:00')
    assert first==normalized(t,body) and first[0]['observation_id']!=second[0]['observation_id']
    assert first[0]['observation_id']!=normalized(t,body.replace(b',3',b',4'))[0]['observation_id']


def test_archive_bounds_and_empty_or_error_pages_are_rejected(monkeypatch):
    t=s.task('POS_FRENCH','MOM_DAILY','2026-12-01')
    for body in (b'<html>login</html>',b'PKbad',zipped('No daily data')):
        with pytest.raises(ValueError):normalized(t,body)
    with pytest.raises(ValueError):normalized(s.task('POS_CRYPTO_OI','BTCUSDT','2026-12-07'),b'[]')
    with pytest.raises(ValueError):p._xml(b'<!DOCTYPE x [<!ENTITY x "oops">]><x/>')


def workbook(rows, name='TSMOM Factors'):
    from xml.sax.saxutils import escape
    output=io.BytesIO()
    with zipfile.ZipFile(output,'w',zipfile.ZIP_DEFLATED) as z:
        z.writestr('xl/workbook.xml','<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            f'<sheets><sheet name="{name}" sheetId="1" r:id="rId1"/></sheets></workbook>')
        z.writestr('xl/_rels/workbook.xml.rels','<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Target="worksheets/sheet1.xml"/></Relationships>')
        data=[]
        for i,row in enumerate(rows,1):
            cells=''.join(f'<c r="{chr(65+j)}{i}" t="inlineStr"><is><t>{escape(str(v))}</t></is></c>' for j,v in enumerate(row))
            data.append(f'<row r="{i}">{cells}</row>')
        z.writestr('xl/worksheets/sheet1.xml','<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            '<sheetData>'+''.join(data)+'</sheetData></worksheet>')
    return output.getvalue()


def test_aqr_blank_date_header_and_decimal_returns_and_margin_month_end():
    body=workbook([['AQR notes'],['','TSMOM','TSMOM^CM','TSMOM^EQ','TSMOM^FI','TSMOM^FX'],
                   ['31078','.04','-.01','.15','-.02','.05']])
    rows=normalized(s.task('POS_AQR','TSMOM','2026-12-01'),body)
    assert len(rows)==5 and rows[0]['value']==.04 and rows[0]['unit']=='decimal_return'
    body=workbook([['Year-Month',"Debit Balances in Customers' Securities Margin Accounts",
                    "Free Credit Balances in Customers' Cash Accounts","Free Credit Balances in Customers' Securities Margin Accounts"],
                   ['2024-02','1','2','3']])
    rows=normalized(s.task('POS_FINRA_MARGIN','MARGIN','2026-12-01'),body)
    assert len(rows)==3 and rows[0]['observation_date']=='2024-02-29' and rows[0]['unit']=='million_USD'


def test_cboe_daily_rejects_substituted_date_and_distinguishes_oi_and_volume():
    body=b'<input placeholder="yyyy/mm/dd" value="04 December 2026"/><table><tr><th>Ratios</th><th>Value</th></tr>' \
         b'<tr><td>TOTAL PUT/CALL RATIO</td><td>0.9</td></tr></table><table>' \
         b'<tr><th>SUM OF ALL PRODUCTS</th></tr><tr><th>Name</th><th>Call</th><th>Put</th><th>Total</th></tr>' \
         b'<tr><td>VOLUME</td><td>10</td><td>9</td><td>19</td></tr>' \
         b'<tr><td>OPEN INTEREST</td><td>100</td><td>90</td><td>190</td></tr></table>'
    rows=normalized(s.task('POS_CBOE_DAILY','AGGREGATE','2026-12-04'),body)
    assert len(rows)==7 and {r['metric'] for r in rows}>={'put_call_ratio','open_interest_total','volume_total'}
    with pytest.raises(ValueError,match='selected date'):
        normalized(s.task('POS_CBOE_DAILY','AGGREGATE','2026-12-03'),body)
