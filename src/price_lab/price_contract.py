"""DB-free optional observations; core price and legacy signed mappings stay fixed."""
from datetime import date, datetime, timedelta
import math

# Source coverage, not a strategy's exchange filter. TXSE is a registered NMS
# venue and an official Alpaca AssetExchange value; OTC remains outside scope.
US_EQUITY_EXCHANGES=frozenset({'NYSE','NASDAQ','AMEX','ARCA','NYSE_ARCA','NYSEARCA','BATS','TXSE'})

BAR_METADATA={
    'trade_count':'BIGINT','feed':'VARCHAR','turnover_method':'VARCHAR',
    'vwap_method':'VARCHAR','retrieved_at':'TIMESTAMPTZ',
    'is_tradable_bar':'BOOLEAN','exchange':'VARCHAR',
    'unit_change_code':'VARCHAR','price_adjustment_rate':'DOUBLE',
}
ASSET_METADATA={
    'provider_asset_id':'VARCHAR','provider_asset_class':'VARCHAR',
    'active_at_collection':'BOOLEAN','broker_tradable':'BOOLEAN',
    'universe_source':'VARCHAR','observed_at':'TIMESTAMPTZ',
}


def validate_us_asset_identities(records):
    """Within one active snapshot, both symbol and provider ID must be unique.

    A cumulative directory may retain old aliases from earlier observations.
    Those are not evidence of simultaneous ownership.
    """
    by_symbol={};by_id={}
    for row in records:
        if row.get('market')!='us' or row.get('active_at_collection') is not True:
            continue
        asset=row.get('provider_asset_id')
        if asset is None:
            continue
        symbol=row['symbol']
        stamp=row.get('observed_at')
        if (not isinstance(asset,str) or not asset.strip()
                or by_symbol.setdefault((stamp,symbol),asset)!=asset
                or by_id.setdefault((stamp,asset),symbol)!=symbol):
            raise ValueError('Ambiguous active US asset identity')


def validate_us_query(query,rows):
    """Bind raw daily bars to the submitted symbols, feed and session range."""
    def day(value):
        if not isinstance(value,str) or date.fromisoformat(value).isoformat()!=value:
            raise ValueError('Invalid Alpaca query date')
        return value

    if (not isinstance(query,dict) or query.get('adjustment')!='raw'
            or query.get('timeframe')!='1Day' or query.get('feed') not in ('sip','iex')):
        raise ValueError('Invalid Alpaca daily query')
    symbols=query.get('symbols')
    if isinstance(symbols,str):
        symbols=symbols.split(',')
    if (not isinstance(symbols,list) or not symbols
            or any(not isinstance(s,str) or not s or s!=s.strip() or ',' in s for s in symbols)
            or len(set(symbols))!=len(symbols)):
        raise ValueError('Invalid Alpaca query symbols')
    requested=set(symbols)
    if query.get('asof')!='-':
        day(query.get('asof'))
    start=day(query.get('start'))
    end=query.get('end')
    # Legacy day labels are inclusive. The current provider sends the next
    # UTC midnight, which is still the previous session in New York.
    if isinstance(end,str) and end.endswith('T00:00:00Z'):
        end=(date.fromisoformat(day(end[:-10]))-timedelta(days=1)).isoformat()
    else:
        end=day(end)
    for row in rows:
        if (row['market']!='us' or row['symbol'] not in requested or row['currency']!='USD'
                or not start<=row['session_date']<=end or row.get('feed') not in (None,query['feed'])):
            raise ValueError('US bar outside Alpaca query scope')


def validate_metadata(row,contract):
    """Validate only fields supplied, without inserting defaults into signed data."""
    for name,kind in contract.items():
        if name not in row or row[name] is None:continue
        value=row[name]
        if kind=='BIGINT':
            valid=type(value) is int and 0<=value<=2**63-1
        elif kind=='BOOLEAN':valid=type(value) is bool
        elif kind=='VARCHAR':valid=isinstance(value,str) and len(value)<=1024 and '\x00' not in value
        elif kind=='DOUBLE':
            try:valid=type(value) in (int,float) and math.isfinite(value)
            except OverflowError:valid=False
        else:
            valid=False
            if isinstance(value,str) and len(value)<=64:
                try:
                    stamp=datetime.fromisoformat(value.replace('Z','+00:00'))
                    valid=stamp.tzinfo is not None and stamp.utcoffset().total_seconds()==0
                except ValueError:pass
        if not valid:raise ValueError('Invalid optional price metadata: '+name)


def metadata_columns(frame,core,contract):
    """Project allowlisted fields actually present; omission remains omission."""
    return list(core)+[name for name in contract if name in frame and name not in core]


def normalize_frame_metadata(frame,contract):
    """Restore nullable integer columns after DataFrame JSON/parquet projection.

    This applies only to known DataFrame integer metadata. Wire JSON retains
    strict integer validation, including rejection of integral floats and bools.
    """
    import pandas as pd
    result=frame.copy()
    for name,kind in contract.items():
        if kind!='BIGINT' or name not in result:continue
        values=[]
        for value in result[name]:
            if value is None or value is pd.NA or pd.isna(value):
                values.append(None);continue
            if hasattr(value,'item'):value=value.item()
            if type(value) is float and value.is_integer():value=int(value)
            validate_metadata({name:value},{name:kind})
            values.append(value)
        result[name]=pd.array(values,dtype='Int64')
    return result


def benchmark_unit_flags_supported(code,rate):
    """Named KIS ETF raw-price evidence only: cash ex-dates never alter units.

    KIS official master codes: 00 none, 02 dividend, 03 distribution. The chart's
    generic adjustment rate is not a share-unit factor on cash ex-dates.
    """
    if type(rate) not in (int,float):return False
    try:finite=math.isfinite(rate)
    except OverflowError:return False
    return finite and (code=='00' and rate==0 or code in ('02','03'))
