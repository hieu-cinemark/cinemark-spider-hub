"""page_feed chỉ chạy trên Mac (FACEBOOK_PAGE_FEED_LOCAL=1): máy không có cờ chuyển job sang crawl_local:facebook, máy có cờ chạy
thẳng và xả hàng đợi đó. Job không bao giờ bị ack mà mất."""

import asyncio
import json
import time
from typing import ClassVar

import pytest

from social_crawler.consumer import common, dispatch, gates, loop, queues
from social_crawler.consumer.common import (
    FACEBOOK_LOCAL_QUEUE_KEY,
    CrawlJobSkipped,
    QueueHandoffFailed,
)
from social_crawler.consumer.jobs import page_feed as page_feed_job
from social_crawler.runtime import pool

REQUEST = {
    "platform": "facebook",
    "type": "page_feed",
    "run_id": "run-1",
    "page_url": "https://www.facebook.com/example",
    "keyword_id": "k1",
}


PENDING_RESTORED: list[str] = []


class FakeCache:
    lists: ClassVar[dict[str, list[str]]] = {}

    def _l(self, key):
        return FakeCache.lists.setdefault(key, [])

    def lpush_json(self, key, value):
        self._l(key).insert(0, json.dumps(value))

    def claim_json(self, key, processing):
        src = self._l(key)
        if not src:
            return None, None
        raw = src.pop()
        self._l(processing).insert(0, raw)
        return raw, json.loads(raw)

    def ack(self, processing, raw):
        self._l(processing).remove(raw)

    def requeue_processing(self, processing, key):
        moved = 0
        while self._l(processing):
            self._l(key).append(self._l(processing).pop())
            moved += 1
        return moved

    def lrange_json(self, key):
        return [json.loads(raw) for raw in self._l(key)]

    def replace_claim(self, processing, key, raw, new_value):
        if raw not in self._l(processing):
            return False
        self._l(processing).remove(raw)
        self._l(key).insert(0, json.dumps(new_value))
        return True

    def exists(self, key):
        return False


@pytest.fixture(autouse=True)
def page_feed_switch(set_setting):
    """Công tắc dashboard bật sẵn cho mọi test trong file (fixture proxy_settings chưa có khoá mới); test tự tắt khi cần."""
    set_setting("facebook_page_feed_enabled", True)
    set_setting("facebook_page_feed_max_age_hours", 36)

    return set_setting


@pytest.fixture(autouse=True)
def fake_redis(monkeypatch):
    FakeCache.lists = {}
    for module in (dispatch, queues, gates):
        monkeypatch.setattr(module, "RedisCache", FakeCache)
    monkeypatch.setattr(dispatch, "start_task", lambda request: None)
    monkeypatch.setattr(dispatch, "finish_task", lambda request, status, error=None: None)
    monkeypatch.setattr(dispatch, "published_before_stop", lambda request, platform: False)
    monkeypatch.setattr(dispatch, "cancel_requested", lambda run_id=None: False)
    monkeypatch.setattr(dispatch, "is_platform_draining", lambda platform: False)
    monkeypatch.setattr(queues, "is_platform_draining", lambda platform: False)
    monkeypatch.setattr(queues, "_local_gate_reason", lambda platform: None)
    monkeypatch.setattr(queues, "restore_pending", lambda request: PENDING_RESTORED.append(request["run_id"]))
    PENDING_RESTORED.clear()

    async def no_sleep(platform, seconds):
        return None

    monkeypatch.setattr(queues, "sleep_interruptible", no_sleep)
    monkeypatch.setattr(
        queues, "get_proxy_settings", lambda: {"exhausted_max_requeues": 2, "exhausted_backoff_base_seconds": 0.01}
    )


def test_page_feed_is_handed_off_when_flag_absent(monkeypatch):
    monkeypatch.delenv("FACEBOOK_PAGE_FEED_LOCAL", raising=False)

    async def must_not_run(request, **kwargs):
        pytest.fail("VPS không được chạy page_feed")

    monkeypatch.setattr(dispatch, "run_page_feed_spider", must_not_run)

    assert asyncio.run(dispatch.handle_request(dict(REQUEST))) is True
    queued = [json.loads(raw) for raw in FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY]]
    assert queued == [REQUEST]


def test_handoff_failure_is_not_acked(monkeypatch):
    """Redis lỗi lúc chuyển giao thì raise QueueHandoffFailed để vòng Kafka không commit (job không mất)."""
    monkeypatch.delenv("FACEBOOK_PAGE_FEED_LOCAL", raising=False)

    class BrokenCache(FakeCache):
        def lpush_json(self, key, value):
            raise RuntimeError("redis down")

    monkeypatch.setattr(dispatch, "RedisCache", BrokenCache)

    with pytest.raises(QueueHandoffFailed):
        asyncio.run(dispatch.handle_request(dict(REQUEST)))


def test_page_feed_runs_directly_when_flag_present(monkeypatch):
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    ran = []

    async def fake_run(request, **kwargs):
        ran.append(request["run_id"])

    monkeypatch.setattr(dispatch, "run_page_feed_spider", fake_run)

    assert asyncio.run(dispatch.handle_request(dict(REQUEST))) is False
    assert ran == ["run-1"]
    assert FACEBOOK_LOCAL_QUEUE_KEY not in FakeCache.lists


def test_other_facebook_jobs_are_not_handed_off(monkeypatch):
    monkeypatch.delenv("FACEBOOK_PAGE_FEED_LOCAL", raising=False)
    seen = []

    async def fake_comments(request, **kwargs):
        seen.append(request["type"])

    monkeypatch.setattr(dispatch, "run_comments_spider", fake_comments)

    asyncio.run(dispatch.handle_request({"platform": "facebook", "type": "comments", "run_id": "c1"}))
    assert seen == ["comments"]
    assert FACEBOOK_LOCAL_QUEUE_KEY not in FakeCache.lists


def test_job_refuses_to_run_without_flag(monkeypatch):
    monkeypatch.delenv("FACEBOOK_PAGE_FEED_LOCAL", raising=False)

    with pytest.raises(CrawlJobSkipped):
        asyncio.run(page_feed_job.run_page_feed_spider(dict(REQUEST)))


def test_drain_local_queue_only_with_flag(monkeypatch):
    seen = []

    async def handler(request):
        seen.append(request["run_id"])

    monkeypatch.setattr(queues, "handle_request", handler)
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] = [json.dumps(REQUEST)]

    monkeypatch.delenv("FACEBOOK_PAGE_FEED_LOCAL", raising=False)
    asyncio.run(queues.drain_local_queue("facebook"))
    assert seen == []
    assert len(FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY]) == 1

    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    asyncio.run(queues.drain_local_queue("threads"))  # không phải vòng Facebook
    assert seen == []

    asyncio.run(queues.drain_local_queue("facebook"))
    assert seen == ["run-1"]
    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] == []
    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY + ":processing"] == []


def test_drain_local_queue_requeues_when_proxy_exhausted(monkeypatch):
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")

    async def handler(request):
        raise pool.ProxyPoolExhaustedError("no proxy")

    monkeypatch.setattr(queues, "handle_request", handler)
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] = [json.dumps(REQUEST)]

    asyncio.run(queues.drain_local_queue("facebook"))

    queued = [json.loads(raw) for raw in FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY]]
    assert queued == [{**REQUEST, "_proxy_exhausted_retries": 1}]
    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY + ":processing"] == []
    assert PENDING_RESTORED == ["run-1"]  # mục pending được ghi lại để không bị xếp trùng


def test_drain_local_queue_runs_at_most_one_job(monkeypatch):
    """Mỗi lượt chỉ một job: job thứ hai nằm yên trong hàng đợi cho tới lượt sau (sau khi các cổng an toàn chạy lại)."""
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    seen = []

    async def handler(request):
        seen.append(request["run_id"])

    monkeypatch.setattr(queues, "handle_request", handler)
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] = [
        json.dumps({**REQUEST, "run_id": "run-b", "page_url": "https://www.facebook.com/b"}),
        json.dumps(REQUEST),
    ]

    assert asyncio.run(queues.drain_local_queue("facebook")) is True
    assert seen == ["run-1"]
    assert len(FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY]) == 1

    assert asyncio.run(queues.drain_local_queue("facebook")) is True
    assert seen == ["run-1", "run-b"]
    assert asyncio.run(queues.drain_local_queue("facebook")) is False


def test_drain_local_queue_leaves_job_when_gate_blocks(monkeypatch):
    """Giờ yên lặng / trần giờ: không lấy job ra, không chạy, không mất."""
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    monkeypatch.setattr(queues, "_local_gate_reason", lambda platform: "quiet_hours")

    async def handler(request):
        pytest.fail("cổng chặn thì không được chạy job")

    monkeypatch.setattr(queues, "handle_request", handler)
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] = [json.dumps(REQUEST)]

    assert asyncio.run(queues.drain_local_queue("facebook")) is False
    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] == [json.dumps(REQUEST)]
    assert FakeCache.lists.get(FACEBOOK_LOCAL_QUEUE_KEY + ":processing", []) == []


def test_requeue_dropped_when_duplicate_page_already_queued(monkeypatch):
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")

    async def handler(request):
        raise pool.ProxyPoolExhaustedError("no proxy")

    monkeypatch.setattr(queues, "handle_request", handler)
    duplicate = {**REQUEST, "run_id": "run-dup"}
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] = [json.dumps(duplicate), json.dumps(REQUEST)]

    asyncio.run(queues.drain_local_queue("facebook"))

    assert [json.loads(raw) for raw in FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY]] == [duplicate]
    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY + ":processing"] == []


def test_handoff_skips_duplicate_page(monkeypatch):
    """Cùng page_url đã nằm trong crawl_local thì không xếp thêm bản trùng."""
    monkeypatch.delenv("FACEBOOK_PAGE_FEED_LOCAL", raising=False)
    finished = []
    monkeypatch.setattr(
        dispatch, "finish_task", lambda request, status, error=None: finished.append((request["run_id"], status))
    )
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] = [json.dumps(REQUEST)]

    assert asyncio.run(dispatch.handle_request({**REQUEST, "run_id": "run-2"})) is True
    assert len(FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY]) == 1
    assert finished == [("run-2", "skipped")]


def test_drain_local_queue_rejects_other_job_types(monkeypatch):
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")

    async def handler(request):
        pytest.fail("không được chạy job loại khác")

    monkeypatch.setattr(queues, "handle_request", handler)
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] = [json.dumps({"platform": "facebook", "type": "comments"})]

    asyncio.run(queues.drain_local_queue("facebook"))
    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY + ":processing"] == []


def test_recover_local_queue_only_with_flag(monkeypatch):
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY + ":processing"] = [json.dumps(REQUEST)]

    monkeypatch.delenv("FACEBOOK_PAGE_FEED_LOCAL", raising=False)
    queues.recover_local_queue("facebook")
    assert len(FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY + ":processing"]) == 1

    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    queues.recover_local_queue("facebook")
    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] == [json.dumps(REQUEST)]
    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY + ":processing"] == []


def test_loop_wires_local_queue():
    """Vòng Kafka phải xả và khôi phục hàng đợi chỉ-Mac (không thì job chuyển giao nằm im mãi)."""
    assert loop.drain_local_queue is queues.drain_local_queue
    assert loop.recover_local_queue is queues.recover_local_queue


def test_page_feed_handed_off_when_switch_off_even_with_flag(monkeypatch, page_feed_switch):
    """Mac có cờ nhưng công tắc dashboard tắt: job Kafka chuyển sang crawl_local, không chạy, không mất."""
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    page_feed_switch("facebook_page_feed_enabled", False)

    async def must_not_run(request, **kwargs):
        pytest.fail("công tắc tắt thì không được chạy page_feed")

    monkeypatch.setattr(dispatch, "run_page_feed_spider", must_not_run)

    assert asyncio.run(dispatch.handle_request(dict(REQUEST))) is True
    queued = [json.loads(raw) for raw in FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY]]
    assert queued == [REQUEST]


def test_switch_key_missing_defaults_to_off(monkeypatch, set_setting):
    """Dòng proxy_settings cũ thiếu khoá: không raise, coi như tắt."""
    from social_crawler.db import proxy_settings

    values = proxy_settings.get_proxy_settings()
    values.pop("facebook_page_feed_enabled", None)
    values.pop("facebook_page_feed_max_age_hours", None)

    assert common.page_feed_switch_on() is False
    assert common.page_feed_too_old({"published_at": time.time() - 100 * 3600}) is True  # mặc định 36 giờ
    assert common.page_feed_too_old({"published_at": time.time() - 3600}) is False


def test_drain_local_queue_does_nothing_when_switch_off(monkeypatch, page_feed_switch):
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    page_feed_switch("facebook_page_feed_enabled", False)

    async def handler(request):
        pytest.fail("công tắc tắt thì không được xả hàng đợi")

    monkeypatch.setattr(queues, "handle_request", handler)
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] = [json.dumps(REQUEST)]

    asyncio.run(queues.drain_local_queue("facebook"))

    assert len(FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY]) == 1
    assert FakeCache.lists.get(FACEBOOK_LOCAL_QUEUE_KEY + ":processing", []) == []


def test_stale_page_feed_is_dropped_and_task_finished(monkeypatch):
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    finished = []
    monkeypatch.setattr(
        gates, "finish_task", lambda request, status, error=None: finished.append((request["run_id"], status, error))
    )

    async def must_not_run(request, **kwargs):
        pytest.fail("job quá cũ không được chạy")

    monkeypatch.setattr(dispatch, "run_page_feed_spider", must_not_run)
    old = {**REQUEST, "published_at": time.time() - 37 * 3600}

    assert asyncio.run(dispatch.handle_request(old)) is True
    assert finished == [("run-1", "skipped", "stale")]
    assert FACEBOOK_LOCAL_QUEUE_KEY not in FakeCache.lists


def test_stale_page_feed_is_dropped_on_vps_too(monkeypatch):
    """Không đặt cờ (VPS): job quá cũ cũng bị bỏ thay vì chuyển sang crawl_local."""
    monkeypatch.delenv("FACEBOOK_PAGE_FEED_LOCAL", raising=False)
    monkeypatch.setattr(gates, "finish_task", lambda request, status, error=None: None)

    assert asyncio.run(dispatch.handle_request({**REQUEST, "published_at": time.time() - 40 * 3600})) is True
    assert FACEBOOK_LOCAL_QUEUE_KEY not in FakeCache.lists


def test_fresh_and_undated_page_feed_still_run(monkeypatch):
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    ran = []

    async def fake_run(request, **kwargs):
        ran.append(request["run_id"])

    monkeypatch.setattr(dispatch, "run_page_feed_spider", fake_run)

    asyncio.run(dispatch.handle_request({**REQUEST, "run_id": "fresh", "published_at": time.time() - 3600}))
    asyncio.run(dispatch.handle_request({**REQUEST, "run_id": "undated"}))

    assert ran == ["fresh", "undated"]


def test_stale_job_in_local_queue_is_dropped_by_drain(monkeypatch):
    """Job nằm crawl_local lâu rồi Mac mới bật: lần xả bỏ nó (handle_request trả True) và ack, không chạy."""
    monkeypatch.setenv("FACEBOOK_PAGE_FEED_LOCAL", "1")
    monkeypatch.setattr(gates, "finish_task", lambda request, status, error=None: None)
    monkeypatch.setattr(queues, "handle_request", dispatch.handle_request)

    async def must_not_run(request, **kwargs):
        pytest.fail("job quá cũ không được chạy")

    monkeypatch.setattr(dispatch, "run_page_feed_spider", must_not_run)
    FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] = [json.dumps({**REQUEST, "published_at": time.time() - 48 * 3600})]

    asyncio.run(queues.drain_local_queue("facebook"))

    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY] == []
    assert FakeCache.lists[FACEBOOK_LOCAL_QUEUE_KEY + ":processing"] == []
