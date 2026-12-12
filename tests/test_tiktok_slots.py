"""Bộ giới hạn job TikTok chạy cùng lúc: tính giới hạn, tối đa N job song song, đổi giới hạn lúc đang chạy."""

from __future__ import annotations

import asyncio

import pytest

from social_crawler.runtime import tiktok_slots
from social_crawler.runtime.tiktok_slots import TikTokSlotLimiter, resolve_limit


def test_resolve_limit_auto_uses_share_of_total():
    assert resolve_limit(0, 16, 8) == 4
    assert resolve_limit(0, 40, 16) == 10


def test_resolve_limit_explicit_value():
    assert resolve_limit(3, 16, 8) == 3


def test_resolve_limit_is_capped_by_max_lanes():
    assert resolve_limit(10, 16, 4) == 4
    assert resolve_limit(0, 40, 4) == 4


def test_resolve_limit_is_at_least_one():
    assert resolve_limit(0, 2, 4) == 1


def test_max_lanes_from_env(monkeypatch):
    monkeypatch.delenv("TIKTOK_MAX_LANES", raising=False)
    monkeypatch.delenv("TIKTOK_LANES", raising=False)
    assert tiktok_slots.max_lanes_from_env() == 4
    monkeypatch.setenv("TIKTOK_LANES", "2")
    assert tiktok_slots.max_lanes_from_env() == 2  # tên cũ vẫn dùng được
    monkeypatch.setenv("TIKTOK_MAX_LANES", "6")
    assert tiktok_slots.max_lanes_from_env() == 6  # tên mới ưu tiên


class Settings:
    def __init__(self, explicit: int, total: int = 16, ports: int | None = None):
        self.explicit = explicit
        self.total = total
        self.ports = ports

    def read(self):
        return self.explicit, self.total, self.ports


def _make_limiter(settings: Settings, max_lanes: int = 4) -> TikTokSlotLimiter:
    # refresh_seconds=0: đọc lại cài đặt ở mỗi lần hỏi, để test đổi giới hạn tức thì.
    return TikTokSlotLimiter(max_lanes, read_settings=settings.read, refresh_seconds=0)


async def _run_jobs(limiter: TikTokSlotLimiter, count: int, seconds: float, stats: dict) -> None:
    """`count` worker, mỗi worker lặp xin chỗ (như queues._run_one_tiktok_job: không chiếm được thì nghỉ rồi thử lại) rồi chạy một job."""

    async def one_job():
        while True:
            await limiter.current_limit()
            if limiter.try_acquire():
                break
            await asyncio.sleep(0.01)
        try:
            stats["now"] += 1
            stats["peak"] = max(stats["peak"], stats["now"])
            await asyncio.sleep(seconds)
            stats["now"] -= 1
            stats["done"] += 1
        finally:
            limiter.release()

    await asyncio.gather(*[one_job() for _ in range(count)])


def test_limiter_allows_at_most_limit_concurrent_jobs():
    async def scenario():
        limiter = _make_limiter(Settings(explicit=2))
        stats = {"now": 0, "peak": 0, "done": 0}
        await _run_jobs(limiter, 6, 0.05, stats)
        return limiter, stats

    limiter, stats = asyncio.run(scenario())
    assert stats["peak"] == 2
    assert stats["done"] == 6
    assert limiter.running == 0


def test_limiter_respects_max_lanes_cap():
    async def scenario():
        limiter = _make_limiter(Settings(explicit=10), max_lanes=3)
        stats = {"now": 0, "peak": 0, "done": 0}
        await _run_jobs(limiter, 8, 0.03, stats)
        return stats

    assert asyncio.run(scenario())["peak"] == 3


def test_limit_can_be_raised_at_runtime():
    async def scenario():
        settings = Settings(explicit=1)
        limiter = _make_limiter(settings)
        stats = {"now": 0, "peak": 0, "done": 0}
        task = asyncio.create_task(_run_jobs(limiter, 4, 0.3, stats))
        await asyncio.sleep(0.1)
        assert stats["now"] == 1  # mới chỉ một job được chạy
        settings.explicit = 4
        await asyncio.sleep(0.15)
        assert stats["now"] == 4  # worker đang chờ được chạy ngay khi giới hạn tăng
        await task

    asyncio.run(scenario())


def test_lowering_limit_keeps_running_jobs_and_blocks_new_ones():
    async def scenario():
        settings = Settings(explicit=3)
        limiter = _make_limiter(settings)
        stats = {"now": 0, "peak": 0, "done": 0}
        first = asyncio.create_task(_run_jobs(limiter, 3, 0.3, stats))
        await asyncio.sleep(0.1)
        assert stats["now"] == 3
        settings.explicit = 1
        late = asyncio.create_task(_run_jobs(limiter, 2, 0.1, stats))
        await asyncio.sleep(0.1)
        assert stats["now"] == 3  # job đang chạy không bị ngắt, job mới chưa được bắt đầu
        assert stats["done"] == 0
        await first
        await late
        assert stats["done"] == 5

    asyncio.run(scenario())


def test_settings_read_failure_keeps_last_limit():
    async def scenario():
        settings = Settings(explicit=2)
        limiter = _make_limiter(settings)
        assert await limiter.current_limit() == 2

        def broken():
            raise RuntimeError("settings down")

        limiter._read_settings = broken
        assert await limiter.current_limit() == 2

    asyncio.run(scenario())


def test_clamp_to_ports():
    assert tiktok_slots.clamp_to_ports(4, 2) == 2
    assert tiktok_slots.clamp_to_ports(4, 0) == 1
    assert tiktok_slots.clamp_to_ports(4, None) == 4
    assert tiktok_slots.clamp_to_ports(1, 3) == 1


def test_limiter_limit_is_clamped_by_port_count():
    async def scenario():
        settings = Settings(explicit=0, total=16, ports=2)
        limiter = _make_limiter(settings)
        assert await limiter.current_limit() == 2
        settings.ports = 3
        assert await limiter.current_limit() == 3
        settings.ports = None
        assert await limiter.current_limit() == 4

    asyncio.run(scenario())


def _patched_limiter(monkeypatch, released: list):
    limiter = _make_limiter(Settings(explicit=1))
    monkeypatch.setattr(tiktok_slots, "_limiter", limiter)
    monkeypatch.setattr(tiktok_slots, "release_lane_ports", lambda: released.append(True))
    return limiter


def test_try_acquire_uses_cached_limit_without_awaiting():
    async def scenario():
        limiter = _make_limiter(Settings(explicit=2))
        await limiter.current_limit()
        assert limiter.try_acquire()
        assert limiter.try_acquire()
        assert not limiter.try_acquire()  # đủ 2 job: không chen thêm
        assert limiter.running == 2
        limiter.release()
        assert limiter.try_acquire()

    asyncio.run(scenario())


def test_try_hold_slot_and_drop(monkeypatch):
    limiter = _make_limiter(Settings(explicit=1))
    monkeypatch.setattr(tiktok_slots, "_limiter", limiter)

    async def scenario():
        assert await tiktok_slots.try_hold_slot()
        assert not await tiktok_slots.try_hold_slot()
        tiktok_slots.drop_slot()
        assert limiter.running == 0

    asyncio.run(scenario())


def test_finish_job_releases_slot_and_ports(monkeypatch):
    released = []
    limiter = _patched_limiter(monkeypatch, released)

    async def scenario():
        assert await tiktok_slots.try_hold_slot()
        await tiktok_slots.finish_job(True)
        assert limiter.running == 0

    asyncio.run(scenario())
    assert released == [True]


def test_finish_job_skips_port_release_when_asked(monkeypatch):
    """Job bị bỏ qua trước khi bắt đầu: chỉ nhả chỗ, không đụng cổng proxy."""
    released = []
    limiter = _patched_limiter(monkeypatch, released)

    async def scenario():
        assert await tiktok_slots.try_hold_slot()
        await tiktok_slots.finish_job(False)
        assert limiter.running == 0

    asyncio.run(scenario())
    assert released == []


def test_finish_job_releases_slot_even_if_port_release_fails(monkeypatch):
    limiter = _make_limiter(Settings(explicit=1))
    monkeypatch.setattr(tiktok_slots, "_limiter", limiter)

    def broken():
        raise RuntimeError("redis down")

    monkeypatch.setattr(tiktok_slots, "release_lane_ports", broken)

    async def scenario():
        assert await tiktok_slots.try_hold_slot()
        with pytest.raises(RuntimeError):
            await tiktok_slots.finish_job(True)
        assert limiter.running == 0

    asyncio.run(scenario())


def test_unknown_port_count_keeps_previous_limit():
    """Đếm cổng lỗi (raise) thì giữ giới hạn trước đó, không tụt về 1."""

    async def scenario():
        settings = Settings(explicit=0, total=16, ports=None)
        limiter = _make_limiter(settings)
        assert await limiter.current_limit() == 4

        def broken():
            raise RuntimeError("no ports")

        limiter._read_settings = broken
        assert await limiter.current_limit() == 4

    asyncio.run(scenario())


def test_read_lane_settings_zero_ports_raises(monkeypatch):
    from social_crawler.clients import proxy_provider
    from social_crawler.db import proxy_settings

    values = {"tiktok_lanes": 0, "lanes_total": 16, "tiktok_synthetic_provider": "tiktok_us"}
    monkeypatch.setattr(proxy_settings, "get_proxy_settings", lambda: values)
    monkeypatch.setattr(proxy_provider, "lane_port_count", lambda key: 0)
    with pytest.raises(RuntimeError):
        tiktok_slots.read_lane_settings()
    monkeypatch.setattr(proxy_provider, "lane_port_count", lambda key: 3)
    assert tiktok_slots.read_lane_settings() == (0, 16, 3)
