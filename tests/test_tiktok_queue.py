"""TikTok đi qua hàng đợi Redis (như YouTube): dispatch chuyển message vào hàng đợi, worker xin chỗ ở bộ giới hạn rồi mới lấy job."""

from __future__ import annotations

import asyncio
import json

import pytest

from social_crawler.consumer import dispatch, queues
from social_crawler.consumer.common import TIKTOK_QUEUE_KEY, CrawlJobRetryable
from social_crawler.runtime import tiktok_slots
from social_crawler.runtime.tiktok_slots import TikTokSlotLimiter


class FakeCache:
    """Giả lập đúng ngữ nghĩa RedisCache cho hàng đợi: lpush đầu danh sách, claim = LMOVE từ cuối sang đầu processing."""

    def __init__(self):
        self.lists: dict[str, list[str]] = {}

    def _list(self, key):
        return self.lists.setdefault(key, [])

    def lpush_json(self, key, value):
        self._list(key).insert(0, json.dumps(value))

    def claim_json(self, key, processing):
        if not self._list(key):
            return None, None
        raw = self._list(key).pop()
        self._list(processing).insert(0, raw)
        return raw, json.loads(raw)

    def ack(self, processing, raw):
        self._list(processing).remove(raw)

    def requeue_processing(self, processing, key):
        moved = 0
        while self._list(processing):
            self._list(key).append(self._list(processing).pop())
            moved += 1
        return moved

    def queued(self):
        return [json.loads(raw) for raw in reversed(self._list(TIKTOK_QUEUE_KEY))]


@pytest.fixture
def cache(monkeypatch):
    fake = FakeCache()
    monkeypatch.setattr(dispatch, "RedisCache", lambda: fake)
    monkeypatch.setattr(queues, "RedisCache", lambda: fake)
    return fake


@pytest.fixture
def fast_worker(monkeypatch):
    """Worker chạy nhanh: không đụng Redis/DB thật, không nghỉ giữa các job."""
    released = []

    async def no_sleep(platform, seconds):
        return False

    monkeypatch.setattr(queues, "TIKTOK_IDLE_POLL_SECONDS", 0.01)
    monkeypatch.setattr(queues, "sleep_interruptible", no_sleep)
    monkeypatch.setattr(queues, "is_platform_draining", lambda platform: False)
    monkeypatch.setattr(queues, "pause_seconds", lambda prefix: 0.0)
    monkeypatch.setattr(queues, "clear_leftover_job_key", lambda platform: None)
    monkeypatch.setattr(
        queues,
        "get_proxy_settings",
        lambda: {
            "exhausted_max_requeues": 2,
            "exhausted_backoff_base_seconds": 0,
            "exhausted_backoff_growth_factor": 1,
            "exhausted_backoff_max_seconds": 0,
        },
    )
    monkeypatch.setattr(tiktok_slots, "release_lane_ports", lambda: released.append(True))
    return released


def _use_limit(monkeypatch, explicit: int, max_lanes: int = 5) -> TikTokSlotLimiter:
    limiter = TikTokSlotLimiter(
        max_lanes, read_settings=lambda: (explicit, 16, None), refresh_seconds=0, wait_seconds=0.05
    )
    monkeypatch.setattr(tiktok_slots, "_limiter", limiter)
    return limiter


async def _run_workers(worker_count: int, until, timeout: float = 5.0) -> None:
    tasks = [asyncio.create_task(queues.run_tiktok_lane(lane)) for lane in range(worker_count)]
    try:
        async with asyncio.timeout(timeout):
            while not until():
                await asyncio.sleep(0.01)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def test_dispatch_routes_tiktok_to_redis_queue(cache, monkeypatch):
    monkeypatch.setattr(dispatch, "run_spider", lambda request: pytest.fail("không được chạy job trong vòng Kafka"))
    request = {"platform": "tiktok", "type": "comments", "run_id": "r1", "post_id": "p1"}
    assert asyncio.run(dispatch.handle_request(request)) is True
    assert cache.queued() == [request]


def test_dispatch_keeps_fifo_order(cache):
    for index in range(3):
        asyncio.run(dispatch.handle_request({"platform": "tiktok", "run_id": f"r{index}", "keyword": "k"}))
    assert [item["run_id"] for item in cache.queued()] == ["r0", "r1", "r2"]
    _raw, first = cache.claim_json(TIKTOK_QUEUE_KEY, "processing")
    assert first["run_id"] == "r0"


def test_dispatch_does_not_requeue_request_that_already_has_a_lane(cache, monkeypatch):
    ran = []

    async def fake_spider(request):
        ran.append(request["run_id"])

    monkeypatch.setattr(dispatch, "run_spider", fake_spider)
    monkeypatch.setattr(dispatch, "_already_done", lambda run_id: False)
    monkeypatch.setattr(dispatch, "_mark_done", lambda run_id: None)
    monkeypatch.setattr(dispatch, "cancel_requested", lambda **kwargs: False)
    monkeypatch.setattr(dispatch, "published_before_stop", lambda *args, **kwargs: False)
    monkeypatch.setattr(dispatch, "is_platform_draining", lambda platform: False)
    monkeypatch.setattr(dispatch, "start_task", lambda request: None)
    monkeypatch.setattr(dispatch, "finish_task", lambda *args, **kwargs: None)
    request = {"platform": "tiktok", "run_id": "r1", "keyword": "k", "_lane": 2}
    assert asyncio.run(dispatch.handle_request(request)) is False
    assert ran == ["r1"]
    assert cache.queued() == []


def test_workers_respect_limiter_limit(cache, fast_worker, monkeypatch):
    _use_limit(monkeypatch, explicit=3)
    state = {"now": 0, "peak": 0, "done": 0}

    async def fake_handle(request):
        state["now"] += 1
        state["peak"] = max(state["peak"], state["now"])
        await asyncio.sleep(0.1)
        state["now"] -= 1
        state["done"] += 1
        return False

    monkeypatch.setattr(queues, "handle_request", fake_handle)
    for index in range(5):
        cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": f"r{index}", "keyword": "k"})

    asyncio.run(_run_workers(5, lambda: state["done"] == 5))
    assert state["peak"] == 3
    assert state["done"] == 5
    assert len(fast_worker) == 5  # mỗi job nhả cổng lane khi xong


def test_workers_follow_limit_changes_without_restart(cache, fast_worker, monkeypatch):
    settings = {"explicit": 1}
    limiter = TikTokSlotLimiter(
        4, read_settings=lambda: (settings["explicit"], 16, None), refresh_seconds=0, wait_seconds=0.05
    )
    monkeypatch.setattr(tiktok_slots, "_limiter", limiter)
    state = {"now": 0, "peak": 0, "done": 0}

    async def fake_handle(request):
        state["now"] += 1
        state["peak"] = max(state["peak"], state["now"])
        await asyncio.sleep(0.05)
        state["now"] -= 1
        state["done"] += 1
        return False

    monkeypatch.setattr(queues, "handle_request", fake_handle)
    for index in range(4):
        cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": f"r{index}"})

    asyncio.run(_run_workers(4, lambda: state["done"] == 4))
    assert state["peak"] == 1
    state.update(peak=0, done=0)
    settings["explicit"] = 4
    for index in range(4):
        cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": f"s{index}"})

    asyncio.run(_run_workers(4, lambda: state["done"] == 4))
    assert state["peak"] == 4


def test_worker_sets_lane_on_request(cache, fast_worker, monkeypatch):
    _use_limit(monkeypatch, explicit=1)
    seen = []

    async def fake_handle(request):
        seen.append(request)
        return False

    monkeypatch.setattr(queues, "handle_request", fake_handle)
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "r1"})
    asyncio.run(_run_workers(1, lambda: len(seen) == 1))
    assert seen[0]["_lane"] == 0
    assert seen[0]["platform"] == "tiktok"
    assert cache.lists[f"{TIKTOK_QUEUE_KEY}:processing"] == []  # đã ack


def test_retryable_failure_goes_back_to_redis_queue(cache, fast_worker, monkeypatch):
    _use_limit(monkeypatch, explicit=1)
    attempts = []

    async def fake_handle(request):
        attempts.append(dict(request))
        if len(attempts) == 1:
            raise CrawlJobRetryable("tiktok spider could not lease a proxy port (exit 75)")
        return False

    monkeypatch.setattr(queues, "handle_request", fake_handle)
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "r1", "keyword": "k"})
    asyncio.run(_run_workers(1, lambda: len(attempts) == 2))
    assert "_proxy_exhausted_retries" not in attempts[0]
    assert attempts[1]["_proxy_exhausted_retries"] == 1
    assert cache.queued() == []
    assert cache.lists[f"{TIKTOK_QUEUE_KEY}:processing"] == []


def test_retryable_failure_gives_up_at_max_requeues(cache, fast_worker, monkeypatch):
    _use_limit(monkeypatch, explicit=1)
    attempts = []

    async def fake_handle(request):
        attempts.append(dict(request))
        raise CrawlJobRetryable("tiktok spider could not lease a proxy port (exit 75)")

    monkeypatch.setattr(queues, "handle_request", fake_handle)
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "r1"})

    async def scenario():
        await _run_workers(1, lambda: len(attempts) >= 3)
        await asyncio.sleep(0.1)

    asyncio.run(scenario())
    assert len(attempts) == 3  # lần đầu + 2 lần xếp lại (exhausted_max_requeues = 2)
    assert cache.queued() == []


def test_unexpected_error_is_dropped_not_requeued(cache, fast_worker, monkeypatch):
    _use_limit(monkeypatch, explicit=1)
    attempts = []

    async def fake_handle(request):
        attempts.append(request)
        raise ValueError("bad payload")

    monkeypatch.setattr(queues, "handle_request", fake_handle)
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "r1"})

    async def scenario():
        await _run_workers(1, lambda: len(attempts) == 1)
        await asyncio.sleep(0.1)

    asyncio.run(scenario())
    assert len(attempts) == 1
    assert cache.queued() == []


def test_drain_drops_queued_tiktok_jobs(cache, fast_worker, monkeypatch):
    _use_limit(monkeypatch, explicit=2)
    finished = []
    monkeypatch.setattr(dispatch, "_already_done", lambda run_id: False)
    monkeypatch.setattr(dispatch, "cancel_requested", lambda **kwargs: False)
    monkeypatch.setattr(dispatch, "published_before_stop", lambda *args, **kwargs: False)
    monkeypatch.setattr(dispatch, "is_platform_draining", lambda platform: True)
    monkeypatch.setattr(dispatch, "start_task", lambda request: None)
    monkeypatch.setattr(
        dispatch, "finish_task", lambda request, status, error=None: finished.append((request["run_id"], status))
    )
    monkeypatch.setattr(dispatch, "run_spider", lambda request: pytest.fail("job bị drain không được chạy"))
    for index in range(3):
        asyncio.run(dispatch.handle_request({"platform": "tiktok", "run_id": f"r{index}", "keyword": "k"}))
    assert len(cache.queued()) == 3

    asyncio.run(_run_workers(2, lambda: len(finished) == 3))
    assert sorted(finished) == [("r0", "skipped"), ("r1", "skipped"), ("r2", "skipped")]
    assert cache.queued() == []


def test_drain_lets_bypass_drain_job_run(cache, fast_worker, monkeypatch):
    _use_limit(monkeypatch, explicit=1)
    ran = []

    async def fake_spider(request):
        ran.append(request["run_id"])

    monkeypatch.setattr(dispatch, "_already_done", lambda run_id: False)
    monkeypatch.setattr(dispatch, "_mark_done", lambda run_id: None)
    monkeypatch.setattr(dispatch, "cancel_requested", lambda **kwargs: False)
    monkeypatch.setattr(dispatch, "published_before_stop", lambda *args, **kwargs: False)
    monkeypatch.setattr(dispatch, "is_platform_draining", lambda platform: True)
    monkeypatch.setattr(dispatch, "start_task", lambda request: None)
    monkeypatch.setattr(dispatch, "finish_task", lambda *args, **kwargs: None)
    monkeypatch.setattr(dispatch, "run_spider", fake_spider)
    asyncio.run(dispatch.handle_request({"platform": "tiktok", "run_id": "r1", "keyword": "k", "bypass_drain": True}))

    asyncio.run(_run_workers(1, lambda: ran == ["r1"]))


def test_job_cancel_skips_queued_tiktok_job(cache, fast_worker, monkeypatch):
    _use_limit(monkeypatch, explicit=1)
    finished = []
    monkeypatch.setattr(dispatch, "_already_done", lambda run_id: False)
    monkeypatch.setattr(dispatch, "cancel_requested", lambda **kwargs: True)
    monkeypatch.setattr(
        dispatch, "finish_task", lambda request, status, error=None: finished.append((request["run_id"], status))
    )
    monkeypatch.setattr(dispatch, "run_spider", lambda request: pytest.fail("job đã bấm Dừng không được chạy"))
    asyncio.run(dispatch.handle_request({"platform": "tiktok", "run_id": "r1", "keyword": "k"}))
    asyncio.run(_run_workers(1, lambda: finished == [("r1", "skipped")]))


def test_recover_moves_unfinished_jobs_back(cache):
    cache._list(f"{TIKTOK_QUEUE_KEY}:processing").insert(0, json.dumps({"platform": "tiktok", "run_id": "r1"}))
    queues.recover_tiktok_queue()
    assert [item["run_id"] for item in cache.queued()] == ["r1"]
    assert cache._list(f"{TIKTOK_QUEUE_KEY}:processing") == []
