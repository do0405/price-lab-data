"""One production schedule drives cloud and local price-priority guards."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import pytest

from price_lab import price_schedule as schedule


def local(day, time):
    return datetime.fromisoformat(day+'T'+time).replace(tzinfo=ZoneInfo('Asia/Seoul'))


@pytest.mark.parametrize('day,time,expected',[
    ('2026-12-05','10:19:59',False),('2026-12-05','10:20',True),
    ('2026-12-05','10:59:59',True),('2026-12-05','11:00',False),
    ('2026-12-05','14:09:59',False),('2026-12-05','14:10',True),
    ('2026-12-05','14:49:59',True),('2026-12-05','14:50',False),
    ('2026-12-06','14:20',False),('2026-12-07','14:20',False),
    ('2026-12-05','08:09:59',False),('2026-12-05','08:10',True),
    ('2026-12-05','08:49:59',True),('2026-12-05','08:50',False),
    ('2026-12-06','08:20',False),('2026-12-07','08:20',True),
    ('2026-12-05','20:26:59',False),('2026-12-05','20:27',True),
    ('2026-12-05','21:06:59',True),('2026-12-05','21:07',False),
    ('2026-12-04','15:27',True),('2026-12-04','16:51:59',True),
    ('2026-12-04','16:52',False),('2026-12-04','16:57',True),
    ('2026-12-04','17:37',False),('2026-12-04','18:07',True),
    ('2026-12-04','19:07',True),('2026-12-05','15:37',False),
    ('2026-12-05','09:37',False),('2026-12-05','03:17',False),
])
def test_actual_workflow_windows(day,time,expected):
    instant=local(day,time)
    assert schedule.price_window(instant) is expected
    assert schedule.price_window(instant.astimezone(timezone.utc)) is expected


def test_every_actual_collection_trigger_is_protected_and_verification_is_not():
    starts=schedule.collection_schedule()
    assert len(starts)==7
    assert all(zone=='Asia/Seoul' for _,zone in starts)
    for cron,zone in starts:
        minutes,hours,days=schedule._fields(cron)
        for delta in range(7):
            day=local('2026-12-07','00:00')+timedelta(days=delta)
            if day.isoweekday()%7 not in days:continue
            for hour in hours:
                for minute in minutes:
                    assert schedule.price_window(day.replace(hour=hour,minute=minute))


def test_workflow_is_source_of_truth_and_midnight_windows_work(tmp_path):
    path=tmp_path/'daily.yml'
    path.write_text("on:\n  schedule:\n    - cron: '3 0 * * *'\n      timezone: Asia/Seoul\n    - cron: '17 */6 * * *'\n  workflow_dispatch:\nenv:\n  INTEGRATION_ONLY: ${{ github.event.schedule == '17 */6 * * *' }}\n")
    assert schedule.price_window(local('2026-12-05','23:54'),workflow=path)
    assert not schedule.price_window(local('2026-12-06','00:33'),workflow=path)
    assert schedule.collection_schedule(path)==(('3 0 * * *','Asia/Seoul'),)


def test_unsupported_or_missing_schedule_fails_visibly(tmp_path):
    path=tmp_path/'daily.yml';path.write_text('on:\n  workflow_dispatch:\n')
    with pytest.raises(ValueError,match='schedule'):schedule.collection_schedule(path)
    path.write_text("on:\n  schedule:\n    - cron: '3 0 1 * *'\n      timezone: Asia/Seoul\n  workflow_dispatch:\n")
    with pytest.raises(ValueError,match='daily or weekly'):schedule.price_window(local('2026-12-05','00:03'),workflow=path)
    with pytest.raises(ValueError,match='aware'):schedule.price_window(datetime(2026,12,5))


def test_cloud_uses_the_shared_guard():
    import importlib.util
    path=Path(__file__).resolve().parents[1]/'scripts/reference_pipeline.py'
    spec=importlib.util.spec_from_file_location('guarded_reference',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    assert module.price_window is schedule.price_window


def test_step_values_from_a_start_extend_to_end_of_field():
    assert schedule._values('20/15',59)=={20,35,50}
    assert schedule._values('*/6',23)=={0,6,12,18}
    assert schedule._values('10-20/5',59)=={10,15,20}
    with pytest.raises(ValueError,match='step'):schedule._values('20/',59)
