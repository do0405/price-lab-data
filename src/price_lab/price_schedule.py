"""Price-priority windows owned by the actual daily Actions schedule.

Read only the repository's simple on.schedule YAML block, not arbitrary YAML.
Unknown forms fail visibly so a trigger edit cannot silently lose protection.
Verification-only triggers are selected by the workflow's INTEGRATION_ONLY rule.
"""
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path
import re
from zoneinfo import ZoneInfo

WORKFLOW=Path(__file__).resolve().parents[2]/'.github/workflows/daily-prices.yml'


@lru_cache(maxsize=4)
def _schedule_text(text):
    entries=[];inside=False
    for original in text.splitlines():
        line=original.split('#',1)[0].rstrip()
        if line=='  schedule:':inside=True;continue
        if not inside or not line.strip():continue
        if not line.startswith('    '):break
        cron=re.fullmatch(r"    - cron: ['\"]([^'\"]+)['\"]",line)
        zone=re.fullmatch(r'      timezone: ([A-Za-z0-9_/+\-]+)',line)
        if cron:entries.append([cron[1],'UTC'])
        elif zone and entries:entries[-1][1]=zone[1]
        else:raise ValueError('Unsupported daily price schedule YAML')
    if not entries:raise ValueError('Daily price schedule is missing')
    integration=re.search(r'(?m)^\s*INTEGRATION_ONLY: ([^\n]+)',text)
    verify=set(re.findall(r"github\.event\.schedule\s*==\s*'([^']+)'",integration[1])) if integration else set()
    result=tuple((cron,zone) for cron,zone in entries if cron not in verify)
    if not result:raise ValueError('Daily price collection schedule is missing')
    return result


def collection_schedule(workflow=WORKFLOW):
    return _schedule_text(Path(workflow).read_text(encoding='utf-8-sig'))


def _values(field,maximum):
    values=set()
    for part in field.split(','):
        base,separator,step=part.partition('/')
        if separator and not step:raise ValueError('Invalid daily price cron step')
        step=int(step) if step else 1
        if step<1:raise ValueError('Invalid daily price cron step')
        if base=='*':start,end=0,maximum
        elif '-' in base:start,end=map(int,base.split('-'))
        else:
            start=int(base);end=maximum if separator else start
        if not 0<=start<=end<=maximum:raise ValueError('Invalid daily price cron range')
        values.update(range(start,end+1,step))
    return values


@lru_cache(maxsize=16)
def _fields(cron):
    fields=cron.split()
    if len(fields)!=5 or fields[2:4]!=['*','*']:
        raise ValueError('Price protection supports daily or weekly schedules only')
    return _values(fields[0],59),_values(fields[1],23),{day%7 for day in _values(fields[4],7)}


def price_window(now,*,workflow=WORKFLOW):
    """Protect [-10,+30) minutes around production starts, including weekdays."""
    if now.utcoffset() is None:raise ValueError('Price protection requires an aware datetime')
    for cron,zone in collection_schedule(workflow):
        minutes,hours,days=_fields(cron);local=now.astimezone(ZoneInfo(zone))
        for delta in (-1,0,1):
            day=local.date()+timedelta(days=delta)
            if day.isoweekday()%7 not in days:continue
            for hour in hours:
                for minute in minutes:
                    start=datetime(day.year,day.month,day.day,hour,minute,tzinfo=local.tzinfo)
                    if start-timedelta(minutes=10)<=local<start+timedelta(minutes=30):return True
    return False
