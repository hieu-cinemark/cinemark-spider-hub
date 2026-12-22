"""TikTok đi qua hàng đợi Redis (như YouTube): dispatch chuyển message vào hàng đợi, worker xin chỗ ở bộ giới hạn rồi mới lấy job."""

from __future__ import annotations

import asyncio
import json

import pytest
import redis

from social_crawler.consumer import dispatch, queues
from social_crawler.consumer.common import TIKTOK_QUEUE_KEY, CrawlJobRetryable, QueueHandoffFailed, crawl_job_key
from social_crawler.consumer.gates import retryable_failure
from social_crawler.consumer.jobs import youtube as youtube_job
from social_crawler.runtime import lanes, tiktok_slots
from social_crawler.runtime.tiktok_slots import TikTokSlotLimiter


class FakeCache:
    """Giả lập đúng ngữ nghĩa RedisCache cho hàng đợi: lpush đầu danh sách, claim = LMOVE từ cuối sang đầu processing."""

    def __init__(self):
        self.lists: dict[str, list[str]] = {}
        self.values: dict[str, object] = {}
        self.renewed: list[tuple[str, int]] = []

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

    def requeue_claim(self, processing, key, raw):
        if raw not in self._list(processing):
            return False
        self._list(processing).remove(raw)
        self._list(key).insert(0, raw)
        return True

    def replace_claim(self, processing, key, raw, new_value):
        if raw not in self._list(processing):
            return False
        self._list(processing).remove(raw)
        self._list(key).insert(0, json.dumps(new_value))
        return True

    def set_nx(self, key, value, ttl_seconds):
        if key in self.values:
            return False
        self.values[key] = value
        return True

    def get(self, key):
        return self.values.get(key)

    def delete(self, key):
        self.values.pop(key, None)

    def delete_if_equals(self, key, value):
        if self.values.get(key) == value:
            del self.values[key]
            return True
        return False

    def expire_if_equals(self, key, value, ttl_seconds):
        if self.values.get(key) != value:
            return False
        self.renewed.append((key, ttl_seconds))
        return True

    def scan_keys(self, pattern):
        prefix = pattern.rstrip("*")
        return [key for key in self.values if key.startswith(prefix)]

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
    monkeypatch.setattr(queues, "TIKTOK_BUSY_REQUEUE_SECONDS", 0.01)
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
    monkeypatch.setattr(tiktok_slots, "lane_holds_ports", lambda: False)
    return released


def _use_limit(monkeypatch, explicit: int, max_lanes: int = 5) -> TikTokSlotLimiter:
    limiter = TikTokSlotLimiter(max_lanes, read_settings=lambda: (explicit, 16, None), refresh_seconds=0)
    monkeypatch.setattr(tiktok_slots, "_limiter", limiter)
    return limiter


async def _run_workers(worker_count: int, until, timeout: float = 5.0) -> None:
    tasks = [asyncio.create_task(queues.run_tiktok_lane(lane)) for lane in range(1, worker_count + 1)]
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
        cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": f"r{index}", "keyword_id": f"k{index}"})

    # Chờ cả bước nhả cổng sau job (chạy sau khi handler xong), không chỉ handler.
    asyncio.run(_run_workers(5, lambda: state["done"] == 5 and len(fast_worker) == 5))
    assert state["peak"] == 3
    assert state["done"] == 5
    assert len(fast_worker) == 5  # mỗi job nhả cổng lane khi xong


def test_workers_follow_limit_changes_without_restart(cache, fast_worker, monkeypatch):
    settings = {"explicit": 1}
    limiter = TikTokSlotLimiter(4, read_settings=lambda: (settings["explicit"], 16, None), refresh_seconds=0)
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
    assert seen[0]["_lane"] == 1
    assert seen[0]["platform"] == "tiktok"
    assert cache.lists[queues.TIKTOK_PROCESSING_KEY] == []  # đã ack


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
    assert cache.lists[queues.TIKTOK_PROCESSING_KEY] == []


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
    cache._list(queues.TIKTOK_PROCESSING_KEY).insert(0, json.dumps({"platform": "tiktok", "run_id": "r1"}))
    queues.recover_tiktok_queue()
    assert [item["run_id"] for item in cache.queued()] == ["r1"]
    assert cache._list(queues.TIKTOK_PROCESSING_KEY) == []


def test_recover_only_takes_own_processing_list(cache, monkeypatch):
    """Restart một tiến trình không được trả job tiến trình khác đang chạy về hàng đợi."""
    other_key = f"{TIKTOK_QUEUE_KEY}:processing:another-host"
    cache._list(other_key).insert(0, json.dumps({"platform": "tiktok", "run_id": "theirs"}))
    cache._list(queues.TIKTOK_PROCESSING_KEY).insert(0, json.dumps({"platform": "tiktok", "run_id": "mine"}))
    queues.recover_tiktok_queue()
    assert [item["run_id"] for item in cache.queued()] == ["mine"]
    assert len(cache._list(other_key)) == 1  # của tiến trình khác vẫn nằm nguyên


def test_recover_takes_old_shared_processing_list_once(cache):
    legacy_key = f"{TIKTOK_QUEUE_KEY}:processing"
    cache._list(legacy_key).insert(0, json.dumps({"platform": "tiktok", "run_id": "old"}))
    queues.recover_tiktok_queue()
    assert [item["run_id"] for item in cache.queued()] == ["old"]
    assert cache._list(legacy_key) == []


def test_recover_clears_own_locks_and_old_kafka_job_key(cache):
    cache.values["crawl_tiktok:lock:search:k1"] = f"{lanes.INSTANCE_ID}:2"
    cache.values["crawl_tiktok:lock:search:k2"] = "another-host:1"
    cache.values["crawl_job:tiktok"] = {"run_id": "stale"}
    queues.recover_tiktok_queue()
    assert "crawl_tiktok:lock:search:k1" not in cache.values
    assert "crawl_tiktok:lock:search:k2" in cache.values
    assert "crawl_job:tiktok" not in cache.values


def test_recover_youtube_only_takes_own_and_legacy_lists(cache):
    own_key = youtube_job.PROCESSING_KEY
    other_key = f"{youtube_job.LEGACY_PROCESSING_KEY}:another-host"
    assert own_key.endswith(lanes.INSTANCE_ID)
    cache._list(own_key).insert(0, json.dumps({"platform": "youtube", "run_id": "mine"}))
    cache._list(other_key).insert(0, json.dumps({"platform": "youtube", "run_id": "theirs", "type": "comments"}))
    cache._list(youtube_job.LEGACY_PROCESSING_KEY).insert(
        0, json.dumps({"platform": "youtube", "run_id": "old", "type": "comments"})
    )
    queues.recover_youtube_queue()
    assert [json.loads(raw)["run_id"] for raw in cache._list(youtube_job.SEARCH_QUEUE_KEY)] == ["mine"]
    assert [json.loads(raw)["run_id"] for raw in cache._list(youtube_job.COMMENTS_QUEUE_KEY)] == ["old"]
    assert len(cache._list(other_key)) == 1


class _DownCache(FakeCache):
    def lpush_json(self, key, value):
        raise redis.ConnectionError("redis down")


@pytest.mark.parametrize("platform", ["tiktok", "youtube"])
def test_dispatch_with_redis_down_raises_retryable_handoff_error(monkeypatch, platform):
    """Redis lỗi lúc chuyển sang hàng đợi: raise lỗi retryable để vòng Kafka KHÔNG commit message (không mất request)."""
    monkeypatch.setattr(dispatch, "RedisCache", lambda: _DownCache())
    with pytest.raises(QueueHandoffFailed) as caught:
        asyncio.run(dispatch.handle_request({"platform": platform, "run_id": "r1", "keyword": "k"}))
    assert retryable_failure(caught.value)
    assert isinstance(caught.value.__cause__, redis.ConnectionError)


def test_kafka_loop_keeps_message_when_handoff_fails():
    """Vòng Kafka phải seek lại đúng offset (không commit) khi gặp QueueHandoffFailed, thay vì đi đường xếp lại cạn proxy."""
    import inspect

    from social_crawler.consumer import loop

    source = inspect.getsource(loop._run_platform_consumer_once)
    handoff_block = source[source.index("if handoff_failed:") : source.index("if proxy_exhausted:")]
    assert "consumer.seek(" in handoff_block
    assert "consumer.commit()" not in handoff_block
    assert "continue" in handoff_block


def test_same_keyword_never_runs_on_two_workers_at_once(cache, fast_worker, monkeypatch):
    _use_limit(monkeypatch, explicit=3)
    running: dict[str, int] = {}
    peak: dict[str, int] = {}
    finished = []

    async def fake_handle(request):
        keyword_id = request["keyword_id"]
        running[keyword_id] = running.get(keyword_id, 0) + 1
        peak[keyword_id] = max(peak.get(keyword_id, 0), running[keyword_id])
        await asyncio.sleep(0.1)
        running[keyword_id] -= 1
        finished.append(request["run_id"])
        return False

    monkeypatch.setattr(queues, "handle_request", fake_handle)
    for run_id, keyword_id in [("a1", "kw-a"), ("a2", "kw-a"), ("b1", "kw-b")]:
        cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": run_id, "keyword_id": keyword_id})
    # Chờ khoá cuối cùng được nhả (xảy ra sau khi handler xong).
    asyncio.run(_run_workers(3, lambda: len(finished) == 3 and not cache.values))
    assert peak == {"kw-a": 1, "kw-b": 1}
    assert sorted(finished) == ["a1", "a2", "b1"]  # job bị khoá không mất, chạy sau khi khoá nhả
    assert cache.values == {}  # mọi khoá đã nhả
    assert cache._list(queues.TIKTOK_PROCESSING_KEY) == []


def test_busy_job_goes_back_to_queue_tail_and_releases_slot(cache, fast_worker, monkeypatch):
    limiter = _use_limit(monkeypatch, explicit=2)
    cache.values["crawl_tiktok:lock:search:kw-a"] = "other:1"
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "a1", "keyword_id": "kw-a"})
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "b1", "keyword_id": "kw-b"})

    async def scenario():
        outcome = await queues._run_one_tiktok_job(cache, 1)
        assert outcome == "busy"
        assert limiter.running == 0
        return [item["run_id"] for item in cache.queued()]

    assert asyncio.run(scenario()) == ["b1", "a1"]  # a1 xuống cuối hàng
    assert cache._list(queues.TIKTOK_PROCESSING_KEY) == []


def test_lock_is_released_when_job_fails(cache, fast_worker, monkeypatch):
    limiter = _use_limit(monkeypatch, explicit=1)

    async def broken(request):
        raise ValueError("bad payload")

    monkeypatch.setattr(queues, "handle_request", broken)
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "r1", "keyword_id": "kw"})
    asyncio.run(queues._run_one_tiktok_job(cache, 1))
    assert cache.values == {}
    assert limiter.running == 0


def test_job_identity_by_request_shape():
    assert queues.tiktok_job_identity({"keyword_id": "7", "keyword": "x"}) == "search:7"
    assert queues.tiktok_job_identity({"type": "comments", "post_id": "p9"}) == "comments:p9"
    assert queues.tiktok_job_identity({"type": "channel_videos", "username": "u1"}) == "channel_videos:u1"
    assert queues.tiktok_job_identity({"type": "comments"}) is None


def test_exhausted_requeue_is_atomic_replace(cache, fast_worker, monkeypatch):
    """Xếp lại cạn proxy gỡ bản cũ khỏi processing và đẩy bản mới trong một thao tác (không có lúc job vắng mặt ở cả hai nơi)."""
    _use_limit(monkeypatch, explicit=1)
    calls = []
    original = cache.replace_claim

    def spy(processing, key, raw, new_value):
        calls.append((processing, key, new_value["_proxy_exhausted_retries"]))
        return original(processing, key, raw, new_value)

    monkeypatch.setattr(cache, "replace_claim", spy)

    async def exhausted(request):
        raise CrawlJobRetryable("exit 75")

    monkeypatch.setattr(queues, "handle_request", exhausted)
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "r1"})
    assert asyncio.run(queues._run_one_tiktok_job(cache, 1)) == "exhausted"
    assert calls == [(queues.TIKTOK_PROCESSING_KEY, TIKTOK_QUEUE_KEY, 1)]
    assert cache._list(queues.TIKTOK_PROCESSING_KEY) == []
    assert [item["_proxy_exhausted_retries"] for item in cache.queued()] == [1]


def test_skipped_job_does_not_release_lane_ports(cache, fast_worker, monkeypatch):
    released = fast_worker
    _use_limit(monkeypatch, explicit=1)

    async def skipped(request):
        return True

    monkeypatch.setattr(queues, "handle_request", skipped)
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "r1"})
    assert asyncio.run(queues._run_one_tiktok_job(cache, 1)) == "skipped"
    assert released == []

    monkeypatch.setattr(tiktok_slots, "lane_holds_ports", lambda: True)  # đã lease cổng rồi mới bị bỏ qua
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "r2"})
    assert asyncio.run(queues._run_one_tiktok_job(cache, 1)) == "skipped"
    assert released == [True]


def test_tiktok_lane_job_keys_do_not_collide_with_kafka_loop_key():
    """Vòng Kafka của TikTok (worker_lane None) dùng crawl_job:tiktok; mọi worker (làn từ 1) có khoá riêng hậu tố :lane<N>."""
    lanes.set_worker_lane(None)
    kafka_key = crawl_job_key("tiktok")
    worker_keys = []
    for lane in range(1, 5):
        lanes.set_worker_lane(lane)
        worker_keys.append(crawl_job_key("tiktok"))
    lanes.set_worker_lane(None)
    assert kafka_key == "crawl_job:tiktok"
    assert worker_keys == [f"crawl_job:tiktok:lane{lane}" for lane in range(1, 5)]
    assert kafka_key not in worker_keys


def test_lock_is_renewed_while_job_runs_and_released_after(cache, fast_worker, monkeypatch):
    """Khoá độc quyền có TTL cố định: job chạy lâu hơn TTL thì phải được gia hạn, xong thì nhả đúng khoá của mình."""
    _use_limit(monkeypatch, explicit=1)
    monkeypatch.setattr(queues, "TIKTOK_LOCK_RENEW_SECONDS", 0.01)

    async def slow(request):
        await asyncio.sleep(0.1)
        return False

    monkeypatch.setattr(queues, "handle_request", slow)
    cache.lpush_json(TIKTOK_QUEUE_KEY, {"platform": "tiktok", "run_id": "r1", "keyword_id": "kw"})
    asyncio.run(queues._run_one_tiktok_job(cache, 1))
    assert len(cache.renewed) >= 2
    assert cache.renewed[0] == ("crawl_tiktok:lock:search:kw", queues.TIKTOK_LOCK_TTL_SECONDS)
    renewed_count = len(cache.renewed)
    assert cache.values == {}

    async def no_more_renewals():
        await asyncio.sleep(0.05)

    asyncio.run(no_more_renewals())
    assert len(cache.renewed) == renewed_count


def test_renew_stops_when_lock_was_taken_over(cache, monkeypatch):
    monkeypatch.setattr(queues, "TIKTOK_LOCK_RENEW_SECONDS", 0.01)
    cache.values["crawl_tiktok:lock:search:kw"] = "someone-else:1"
    asyncio.run(asyncio.wait_for(queues._renew_tiktok_lock(cache, "crawl_tiktok:lock:search:kw", "me:1"), 1))
    assert cache.renewed == []
