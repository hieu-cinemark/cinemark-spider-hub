from typing import ClassVar

"""consumer.queues: làn ưu tiên Redis là hàng đợi tin cậy - job dở được trả lại khi khởi động, cạn proxy thì xếp lại."""

import asyncio
import json

from social_crawler.consumer import gates, loop, queues
from social_crawler.runtime import lanes, pool


def processing_key(queue: str, platform: str) -> str:
    """Danh sách đang chạy của instance này (làn ưu tiên / hàng đợi rảnh tách theo instance)."""
    return f"{queue}:{platform}:processing:{lanes.INSTANCE_ID}"


class FakeCache:
    lists: ClassVar[dict[str, list[str]]] = {}

    def __init__(self) -> None:
        pass

    def _l(self, key):
        return FakeCache.lists.setdefault(key, [])

    def claim_json(self, key, processing):
        src = self._l(key)
        if not src:
            return None, None
        raw = src.pop()  # RIGHT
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

    def lpush_json(self, key, value):
        self._l(key).insert(0, json.dumps(value))

    def replace_claim(self, processing, key, raw, new_value):
        if raw not in self._l(processing):
            return False
        self._l(processing).remove(raw)
        self._l(key).insert(0, json.dumps(new_value))
        return True


def _setup(monkeypatch, handler):
    FakeCache.lists = {}
    monkeypatch.setattr(gates, "RedisCache", FakeCache)
    monkeypatch.setattr(queues, "RedisCache", FakeCache)
    monkeypatch.setattr(loop, "is_platform_draining", lambda platform: False)
    monkeypatch.setattr(gates, "is_platform_draining", lambda platform: False)
    monkeypatch.setattr(queues, "is_platform_draining", lambda platform: False)
    monkeypatch.setattr(loop, "handle_request", handler)
    monkeypatch.setattr(queues, "handle_request", handler)
    monkeypatch.setattr(
        loop, "get_proxy_settings", lambda: {"exhausted_max_requeues": 2, "exhausted_backoff_base_seconds": 0.01}
    )
    monkeypatch.setattr(
        queues, "get_proxy_settings", lambda: {"exhausted_max_requeues": 2, "exhausted_backoff_base_seconds": 0.01}
    )

    async def no_sleep(platform, seconds):
        return None

    monkeypatch.setattr(loop, "sleep_interruptible", no_sleep)
    monkeypatch.setattr(queues, "sleep_interruptible", no_sleep)


def test_done_jobs_are_acked(monkeypatch):
    seen = []

    async def handler(request):
        seen.append(request["run_id"])

    _setup(monkeypatch, handler)
    FakeCache.lists["crawl_priority:facebook"] = [json.dumps({"run_id": "b"}), json.dumps({"run_id": "a"})]
    asyncio.run(queues.drain_priority_queue("facebook"))
    assert seen == ["a", "b"]
    assert FakeCache.lists[processing_key("crawl_priority", "facebook")] == []


def test_proxy_exhausted_job_is_requeued(monkeypatch):
    async def handler(request):
        raise pool.ProxyPoolExhaustedError("no proxy")

    _setup(monkeypatch, handler)
    FakeCache.lists["crawl_priority:facebook"] = [json.dumps({"run_id": "a"})]
    asyncio.run(queues.drain_priority_queue("facebook"))
    assert [json.loads(r) for r in FakeCache.lists["crawl_priority:facebook"]] == [
        {"run_id": "a", "_proxy_exhausted_retries": 1}
    ]
    assert FakeCache.lists[processing_key("crawl_priority", "facebook")] == []


def test_unfinished_jobs_recovered_on_start(monkeypatch):
    _setup(monkeypatch, None)
    FakeCache.lists[processing_key("crawl_priority", "threads")] = [json.dumps({"run_id": "x"})]
    queues.recover_priority_queue("threads")
    assert FakeCache.lists["crawl_priority:threads"] == [json.dumps({"run_id": "x"})]
    assert FakeCache.lists[processing_key("crawl_priority", "threads")] == []


def test_idle_queue_runs_only_account_free_jobs(monkeypatch):
    seen = []

    async def handler(request):
        seen.append(request["type"])

    _setup(monkeypatch, handler)
    cache = FakeCache()
    cache.lpush_json("crawl_idle:facebook", {"type": "post_metrics", "run_id": "a"})
    cache.lpush_json("crawl_idle:facebook", {"type": "comments", "run_id": "b"})  # cần tài khoản -> bỏ

    assert asyncio.run(queues.run_one_idle_job("facebook")) is True
    assert asyncio.run(queues.run_one_idle_job("facebook")) is True
    assert asyncio.run(queues.run_one_idle_job("facebook")) is False  # hết job
    assert seen == ["post_metrics"]
    assert FakeCache.lists[processing_key("crawl_idle", "facebook")] == []  # đều đã ack


def test_recover_only_takes_own_processing_list(monkeypatch):
    """Mac và VPS dùng chung Redis: khởi động lại một máy không được trả job máy kia đang chạy."""
    _setup(monkeypatch, None)
    other = "crawl_priority:threads:processing:another-host"
    FakeCache.lists[other] = [json.dumps({"run_id": "theirs"})]
    FakeCache.lists[processing_key("crawl_priority", "threads")] = [json.dumps({"run_id": "mine"})]
    queues.recover_priority_queue("threads")
    assert [json.loads(r)["run_id"] for r in FakeCache.lists["crawl_priority:threads"]] == ["mine"]
    assert len(FakeCache.lists[other]) == 1


def test_recover_ignores_legacy_list_unless_enabled(monkeypatch):
    _setup(monkeypatch, None)
    monkeypatch.delenv("RECOVER_LEGACY_PROCESSING", raising=False)
    FakeCache.lists["crawl_priority:threads:processing"] = [json.dumps({"run_id": "old"})]
    queues.recover_priority_queue("threads")
    queues.recover_idle_queue("threads")
    assert FakeCache.lists.get("crawl_priority:threads", []) == []
    assert len(FakeCache.lists["crawl_priority:threads:processing"]) == 1


def test_recover_takes_legacy_shared_processing_list(monkeypatch):
    _setup(monkeypatch, None)
    monkeypatch.setenv("RECOVER_LEGACY_PROCESSING", "1")
    FakeCache.lists["crawl_priority:threads:processing"] = [json.dumps({"run_id": "old"})]
    FakeCache.lists["crawl_idle:facebook:processing"] = [json.dumps({"run_id": "old-idle"})]
    queues.recover_priority_queue("threads")
    queues.recover_idle_queue("facebook")
    assert [json.loads(r)["run_id"] for r in FakeCache.lists["crawl_priority:threads"]] == ["old"]
    assert [json.loads(r)["run_id"] for r in FakeCache.lists["crawl_idle:facebook"]] == ["old-idle"]


def test_idle_job_is_requeued_when_proxy_exhausted(monkeypatch):
    async def handler(request):
        raise pool.ProxyPoolExhaustedError("no proxy")

    _setup(monkeypatch, handler)
    FakeCache().lpush_json("crawl_idle:facebook", {"type": "post_metrics", "run_id": "a"})
    assert asyncio.run(queues.run_one_idle_job("facebook")) is True
    assert [json.loads(r) for r in FakeCache.lists["crawl_idle:facebook"]] == [
        {"type": "post_metrics", "run_id": "a", "_proxy_exhausted_retries": 1}
    ]
    assert FakeCache.lists[processing_key("crawl_idle", "facebook")] == []


def test_idle_job_is_dropped_after_max_requeues(monkeypatch):
    async def handler(request):
        raise pool.ProxyPoolExhaustedError("no proxy")

    _setup(monkeypatch, handler)
    monkeypatch.setattr(
        queues, "get_proxy_settings", lambda: {"exhausted_max_requeues": 2, "exhausted_backoff_base_seconds": 0.01}
    )
    FakeCache().lpush_json(
        "crawl_idle:facebook", {"type": "post_metrics", "run_id": "a", "_proxy_exhausted_retries": 2}
    )
    assert asyncio.run(queues.run_one_idle_job("facebook")) is True
    assert FakeCache.lists["crawl_idle:facebook"] == []
    assert FakeCache.lists[processing_key("crawl_idle", "facebook")] == []


def test_warn_instance_setup_lists_other_instances_and_missing_env(monkeypatch):
    _setup(monkeypatch, None)
    monkeypatch.delenv("CRAWLER_INSTANCE_ID", raising=False)
    monkeypatch.delenv("FACEBOOK_SESSION_HOST", raising=False)
    FakeCache.scan_keys = lambda self, pattern: [k for k in FakeCache.lists if k.startswith(pattern.split("*")[0])]
    FakeCache.list_length = lambda self, key: len(self._l(key))
    FakeCache.lists["crawl_priority:facebook:processing:old-host"] = [json.dumps({"run_id": "x"})]
    FakeCache.lists["crawl_idle:facebook:processing:old-host"] = []
    FakeCache.lists[processing_key("crawl_priority", "facebook")] = [json.dumps({"run_id": "mine"})]
    logged = []
    monkeypatch.setattr(queues.logger, "warning", lambda event, **kw: logged.append((event, kw)))
    queues.warn_instance_setup()
    events = dict(logged)
    assert events["instance_env_not_configured"]["missing"] == ["CRAWLER_INSTANCE_ID", "FACEBOOK_SESSION_HOST"]
    assert events["processing_lists_of_other_instances"]["lists"] == {"crawl_priority:facebook:processing:old-host": 1}


def test_recover_processing_script_is_dry_run_by_default(monkeypatch):
    from scripts import recover_processing

    FakeCache.lists = {}
    FakeCache.list_length = lambda self, key: len(self._l(key))
    FakeCache.lists["crawl_priority:facebook:processing:old-host"] = [json.dumps({"run_id": "x"})]
    cache = FakeCache()
    assert recover_processing.run("old-host", cache, apply=False) == 1
    assert len(FakeCache.lists["crawl_priority:facebook:processing:old-host"]) == 1
    assert recover_processing.run("old-host", cache, apply=True) == 1
    assert FakeCache.lists["crawl_priority:facebook:processing:old-host"] == []
    assert [json.loads(r)["run_id"] for r in FakeCache.lists["crawl_priority:facebook"]] == ["x"]
