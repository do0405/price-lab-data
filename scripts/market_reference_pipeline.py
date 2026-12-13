"""Actions-only entry point; no database, private modules or local paths."""
import argparse
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,default=1200)
    parser.add_argument('--max-requests',type=int,default=50)
    parser.add_argument('--max-batches',type=int,default=100)
    parser.add_argument('--source-scope',choices=('all','sec','gaps','dart','dart-details','kodex','positioning'),default='all')
    args=parser.parse_args()
    if not 60<=args.seconds<=3600 or not 1<=args.max_batches<=100: parser.error('Bounded cloud acquisition required')
    from price_lab.market_reference_pipeline import bootstrap,run
    from price_lab.positioning_sources import KINDS as POSITIONING_KINDS
    result=run(bootstrap(ROOT/'config/market-reference-bootstrap.json'),ROOT/'data/research/market-reference-packages',
               seconds=args.seconds,max_requests=args.max_requests,max_batches=args.max_batches,
               source_kinds=(['SEC_MAP','SEC_FUND_MAP','SEC_CIK_NAMES','SEC_SUBMISSIONS','SEC_FACTS','SEC_ARCHIVE','SEC_PRIMARY'] if args.source_scope=='sec'
                    else ['SEC_CIK_NAMES','SEC_FUND_MAP','YAHOO_PRICE','STOCKANALYSIS_PRICE'] if args.source_scope=='gaps'
                    else ['DART_MASTER','DART_MULTI','DART_XBRL','DART_FULL'] if args.source_scope=='dart'
                    else ['DART_XBRL','DART_FULL'] if args.source_scope=='dart-details'
                    else ['KODEX_PCF','KIND_INDUSTRY','KRX_SECTOR'] if args.source_scope=='kodex'
                    else sorted(POSITIONING_KINDS) if args.source_scope=='positioning' else None))
    if 'duckdb' in sys.modules or 'price_lab.local_credentials' in sys.modules: raise ValueError('Cloud reference runtime imported private/database code')
    print(json.dumps(result),flush=True)


if __name__=='__main__': main()
