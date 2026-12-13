"""Lane TikTok: mỗi lane giữ port proxy riêng; một lane (mặc định) giữ hành vi cũ."""

from __future__ import annotations

from typing import ClassVar

import pytest

from social_crawler.clients import proxy_provider
from social_crawler.consumer.common import crawl_job_key
from social_crawler.runtime import lanes


class FakeCache:
    store: ClassVar[dict[str, object]] = {}

    def set_nx(self, key, value, ttl_seconds):
        if key in self.store:
            return False
        self.store[key] = value
        return True

    def get(self, key):
        return self.store.get(key)

    def set(self, key, value, ttl_seconds=None):
        self.store[key] = value

    def delete(self, key):
        self.store.pop(key, None)

    def scan_keys(self, pattern):
        prefix = pattern.rstrip("*")
        return [key for key in list(self.store) if key.startswith(prefix)]

    def delete_if_equals(self, key, value):
        if self.store.get(key) == value:
            del self.store[key]
            return True
        return False


ROWS = [{"url": "10.0.0.1:8001"}, {"url": "10.0.0.1:8002"}]


@pytest.fixture(autouse=True)
def _reset_lanes():
    yield
    lanes.set_worker_lane(None)
    lanes.set_current_lane(None)


@pytest.fixture
def cache(monkeypatch):
    FakeCache.store = {}
    monkeypatch.setattr("social_crawler.clients.redis.RedisCache", FakeCache)
    monkeypatch.setattr(lanes, "INSTANCE_ID", "vps")
    return FakeCache.store


def _as_lane(monkeypatch, lane: int) -> None:
    monkeypatch.setenv("TIKTOK_MAX_LANES", "4")
    lanes.set_worker_lane(lane)


def test_single_lane_keeps_every_port_and_claims_nothing(monkeypatch, cache):
    monkeypatch.setenv("TIKTOK_MAX_LANES", "1")
    assert proxy_provider._lane_candidates(ROWS) == ROWS
    assert cache == {}


def test_each_lane_holds_one_port_and_keeps_it(monkeypatch, cache):
    _as_lane(monkeypatch, 0)
    assert proxy_provider._lane_candidates(ROWS) == [ROWS[0]]
    _as_lane(monkeypatch, 1)
    assert proxy_provider._lane_candidates(ROWS) == [ROWS[1]]
    _as_lane(monkeypatch, 0)
    assert proxy_provider._lane_candidates(ROWS) == [ROWS[0]]  # lại port của chính nó, không phải của lane kia


def test_lane_without_free_port_gets_nothing(monkeypatch, cache):
    _as_lane(monkeypatch, 0)
    assert proxy_provider._lane_candidates(ROWS[:1]) == [ROWS[0]]
    _as_lane(monkeypatch, 1)
    assert proxy_provider._lane_candidates(ROWS[:1]) == []


def test_lease_returns_none_when_lane_has_no_port(monkeypatch, cache):
    _as_lane(monkeypatch, 1)
    cache[proxy_provider._LANE_PORT_KEY.format(url=ROWS[0]["url"])] = "vps:0"
    monkeypatch.setattr(
        proxy_provider, "get_provider", lambda key: {"key": key, "api_url": "https://reset", "token": ""}
    )
    monkeypatch.setattr(proxy_provider, "_provider_rows", lambda key: ROWS[:1])
    resets = []
    monkeypatch.setattr(proxy_provider, "reset_proxy", lambda *a: resets.append(a) or (True, "1.2.3.4"))
    assert proxy_provider.lease_proxy("tiktok_us") is None
    assert resets == []  # không bao giờ reset IP của port lane khác


def test_release_lane_ports_frees_only_own_ports(monkeypatch, cache):
    _as_lane(monkeypatch, 0)
    assert proxy_provider._lane_candidates(ROWS) == [ROWS[0]]
    _as_lane(monkeypatch, 1)
    assert proxy_provider._lane_candidates(ROWS) == [ROWS[1]]
    monkeypatch.setattr("social_crawler.db.proxy_settings.get_setting", lambda key: "tiktok_us")
    monkeypatch.setattr(
        proxy_provider, "get_provider", lambda key: {"key": key, "api_url": "https://reset", "token": ""}
    )
    monkeypatch.setattr(proxy_provider, "_provider_rows", lambda key: ROWS)
    proxy_provider.release_lane_ports()  # lane 1 nhả cổng của nó
    assert cache == {proxy_provider._LANE_PORT_KEY.format(url=ROWS[0]["url"]): "vps:0"}
    _as_lane(monkeypatch, 2)
    assert proxy_provider._lane_candidates(ROWS) == [ROWS[1]]  # lane khác nhận lại cổng trống


def test_lease_rows_skip_static_port_when_many_lanes(monkeypatch):
    monkeypatch.setenv("TIKTOK_MAX_LANES", "4")
    rows = [{"url": "10.0.0.1:8001"}, {"url": "10.0.0.1:8002"}, {"url": "10.0.0.1:8003"}]
    monkeypatch.setattr(proxy_provider, "_provider_rows", lambda key: rows)
    assert proxy_provider._lease_rows("tiktok_us", {"token": ""}) == rows[1:]  # cổng đầu là static_port
    monkeypatch.setattr(proxy_provider, "_provider_rows", lambda key: rows[:1])
    assert proxy_provider._lease_rows("tiktok_us", {"token": ""}) == rows[:1]  # nguồn một cổng: giữ nguyên
    monkeypatch.setenv("TIKTOK_MAX_LANES", "1")
    monkeypatch.setattr(proxy_provider, "_provider_rows", lambda key: rows)
    assert proxy_provider._lease_rows("tiktok_us", {"token": ""}) == rows  # một lane: dùng hết


def test_lane_port_count_excludes_static_port(monkeypatch):
    monkeypatch.setenv("TIKTOK_MAX_LANES", "4")
    rows = [{"url": "10.0.0.1:8001"}, {"url": "10.0.0.1:8002"}, {"url": "10.0.0.1:8003"}]
    monkeypatch.setattr(proxy_provider, "_provider_rows", lambda key: rows)
    monkeypatch.setattr(
        proxy_provider, "get_provider", lambda key: {"key": key, "api_url": "https://reset", "token": ""}
    )
    assert proxy_provider.lane_port_count("tiktok_us") == 2
    monkeypatch.setattr(proxy_provider, "get_provider", lambda key: None)
    assert proxy_provider.lane_port_count("tiktok_us") is None


def test_lane_owner_without_lane_is_not_lane_zero(monkeypatch, cache):
    monkeypatch.setenv("TIKTOK_MAX_LANES", "4")
    monkeypatch.delenv(lanes.WORKER_LANE_ENV, raising=False)
    lanes.set_worker_lane(None)
    no_lane_owner = proxy_provider._lane_owner()
    assert no_lane_owner is not None
    assert no_lane_owner.startswith("vps:pid-")
    lanes.set_worker_lane(0)
    assert proxy_provider._lane_owner() == "vps:0"


def test_no_lease_for_configured_provider_is_retryable(monkeypatch):
    """Lane không có cổng: TikTokClient raise lỗi có __cause__ ProxyPoolExhaustedError để consumer xếp lại job."""
    from social_crawler.consumer.gates import retryable_failure
    from social_crawler.spiders.tiktok import client as tiktok_client

    monkeypatch.setattr(tiktok_client, "get_setting", lambda key: "tiktok_us")
    monkeypatch.setattr(tiktok_client.proxy_provider, "lease_proxy", lambda key: None)
    monkeypatch.setattr(tiktok_client, "_provider_configured", lambda key: True)
    monkeypatch.setattr(tiktok_client, "RedisCache", lambda: object())
    with pytest.raises(tiktok_client.TikTokNetworkError) as caught:
        tiktok_client.TikTokClient(synthetic=True)
    assert retryable_failure(caught.value)


def test_pid_owner_uses_short_ttl(monkeypatch):
    assert proxy_provider._lane_port_ttl("vps:pid-123") == proxy_provider.NO_LANE_PORT_TTL_SECONDS
    assert proxy_provider._lane_port_ttl("vps:2") == proxy_provider.LANE_PORT_TTL_SECONDS
    assert proxy_provider.NO_LANE_PORT_TTL_SECONDS < proxy_provider.LANE_PORT_TTL_SECONDS


def test_clear_stale_lane_ports_only_clears_own_instance(monkeypatch, cache):
    cache[proxy_provider._LANE_PORT_KEY.format(url="a:1")] = "vps:0"
    cache[proxy_provider._LANE_PORT_KEY.format(url="a:2")] = "vps:pid-9"
    cache[proxy_provider._LANE_PORT_KEY.format(url="a:3")] = "other:1"
    cache[proxy_provider._LANE_PROVIDER_KEY.format(owner="vps:0")] = "tiktok_us"
    assert proxy_provider.clear_stale_lane_ports("vps") == 2
    assert cache == {proxy_provider._LANE_PORT_KEY.format(url="a:3"): "other:1"}


def test_release_uses_provider_remembered_at_lease_time(monkeypatch, cache):
    _as_lane(monkeypatch, 0)
    rows_by_provider = {"old_provider": ROWS, "new_provider": [{"url": "10.9.9.9:1"}]}
    monkeypatch.setattr(
        proxy_provider, "get_provider", lambda key: {"key": key, "api_url": "https://reset", "token": ""}
    )
    monkeypatch.setattr(proxy_provider, "_provider_rows", lambda key: rows_by_provider[key])
    monkeypatch.setattr(proxy_provider, "reset_proxy", lambda *a: (True, "1.2.3.4"))
    assert proxy_provider.lease_proxy("old_provider") is not None
    assert cache[proxy_provider._LANE_PROVIDER_KEY.format(owner="vps:0")] == "old_provider"
    # Cài đặt đổi sang nguồn khác giữa job: vẫn nhả đúng cổng của nguồn cũ.
    monkeypatch.setattr("social_crawler.db.proxy_settings.get_setting", lambda key: "new_provider")
    proxy_provider.release_lane_ports()
    assert cache == {}


def test_running_job_key_and_subprocess_lane(monkeypatch):
    lanes.set_current_lane(None)
    lanes.set_worker_lane(1)
    assert crawl_job_key("tiktok") == "crawl_job:tiktok:lane1"
    assert crawl_job_key("facebook") == "crawl_job:facebook"  # Facebook đọc lane của nó, không đổi
    assert lanes.current_lane() is None
    lanes.set_worker_lane(None)
    monkeypatch.setenv(lanes.WORKER_LANE_ENV, "2")
    assert lanes.worker_lane() == 2



def test_youtube_lane_zero_has_its_own_job_key():
    """Làn YouTube 0 không được trùng key không hậu tố của vòng Kafka YouTube (vòng đó xoá key này mỗi lần khởi động lại)."""
    lanes.set_current_lane(None)
    lanes.set_worker_lane(0)
    try:
        assert crawl_job_key("youtube") == "crawl_job:youtube:lane0"
        assert crawl_job_key("tiktok") == "crawl_job:tiktok"
    finally:
        lanes.set_worker_lane(None)
    assert crawl_job_key("youtube") == "crawl_job:youtube"
