"""Mốc giờ Việt Nam duy nhất: helper vn_time, khoá ngày hạn mức và giờ yên lặng ở ranh giới 17:00 UTC (00:00 VN)."""

from datetime import UTC, date, datetime

from social_crawler.consumer import gates
from social_crawler.core import vn_time
from social_crawler.core.vn_time import VN_TZ, vn_day_key
from social_crawler.runtime import search_budget
from tests.support import cfg


def test_vn_day_key_boundary_at_1700_utc():
    before = datetime(2026, 12, 18, 16, 59, 59, tzinfo=UTC)
    after = datetime(2026, 12, 18, 17, 0, 0, tzinfo=UTC)
    assert vn_day_key(before) == "2026-12-18"
    assert vn_day_key(after) == "2026-12-19"


def test_vn_day_key_naive_is_utc():
    assert vn_day_key(datetime(2026, 12, 18, 17, 30))  # noqa: DTZ001 - cố ý không múi giờ == "2026-12-19"


def test_vn_now_and_today(monkeypatch):
    now = vn_time.vn_now()
    assert now.tzinfo is VN_TZ
    assert isinstance(vn_time.vn_today(), date)
    assert vn_day_key() == vn_time.vn_today().isoformat()


def test_daily_budget_key_resets_at_vn_midnight():
    before = datetime(2026, 12, 18, 16, 59, tzinfo=UTC).astimezone(VN_TZ)
    after = datetime(2026, 12, 18, 17, 0, tzinfo=UTC).astimezone(VN_TZ)
    key_before = search_budget._key("a@x.com", before)
    key_after = search_budget._key("a@x.com", after)
    assert key_before != key_after
    assert "2026-12-18" in key_before
    assert "2026-12-19" in key_after


def test_quiet_hours_at_1700_utc_boundary():
    cfg("meta_quiet_hours", "00:00-05:00")
    just_before = datetime(2026, 12, 18, 16, 59, tzinfo=UTC).astimezone(VN_TZ)
    at_midnight = datetime(2026, 12, 18, 17, 0, tzinfo=UTC).astimezone(VN_TZ)
    assert gates.quiet_seconds_left("facebook", just_before) == 0.0
    assert gates.quiet_seconds_left("facebook", at_midnight) == 5 * 3600
