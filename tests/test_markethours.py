from datetime import datetime

from marketpulse import markethours as mh

NY = mh.NY


def at(y, mo, d, h, mi):
    return datetime(y, mo, d, h, mi, tzinfo=NY)


def test_regular_session_only():
    assert mh.is_open(at(2026, 12, 4, 9, 30))        # Friday open
    assert mh.is_open(at(2026, 12, 4, 15, 59))
    assert not mh.is_open(at(2026, 12, 4, 16, 0))    # closing bell
    assert not mh.is_open(at(2026, 12, 4, 9, 29))
    assert not mh.is_open(at(2026, 12, 5, 12, 0))    # Saturday


def test_next_open_skips_the_weekend_and_handles_ist_input():
    from zoneinfo import ZoneInfo
    friday_night_ist = datetime(2026, 12, 5, 2, 50, tzinfo=ZoneInfo("Asia/Kolkata"))
    assert mh.next_open(friday_night_ist) == at(2026, 12, 7, 9, 30)    # Monday
    assert mh.next_open(at(2026, 12, 7, 8, 0)) == at(2026, 12, 7, 9, 30)  # same morning


def test_daylight_saving_is_new_yorks_not_ours():
    # 9:30 New York is 13:30 UTC in summer and 14:30 UTC in winter
    from zoneinfo import ZoneInfo
    utc = ZoneInfo("UTC")
    assert mh.is_open(datetime(2026, 7, 1, 13, 35, tzinfo=utc))
    assert not mh.is_open(datetime(2026, 12, 1, 13, 35, tzinfo=utc))
