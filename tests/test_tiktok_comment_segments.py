"""Đọc comment TikTok theo đoạn: danh tính mới + cursor xa hơn, gộp theo comment_id, dừng đúng điều kiện."""

import asyncio

import pytest

from social_crawler.constants.tiktok import PROXY_EXHAUSTED_EXIT_CODE
from social_crawler.runtime import pool
from social_crawler.spiders.tiktok.client import TikTokBlockedError, TikTokNetworkError
from social_crawler.spiders.tiktok.features.comments import comments as mod


class _Kafka:
    async def start(self):
        return None

    async def stop(self):
        return None

    async def publish(self, **kwargs):
        return True


class _World:
    """Kịch bản của một video: mỗi client (theo thứ tự tạo) có một hàm trả response theo cursor."""

    def __init__(self, handlers, fail_creation_at=None):
        self.handlers = handlers
        self.fail_creation_at = fail_creation_at
        self.clients_made = 0
        self.cursors_requested = []
        self.android_flags = []
        self.warmed = 0


def _make_client_class(world):
    class _Client:
        def __init__(self, *args, android=False, **kwargs):
            if world.fail_creation_at is not None and world.clients_made >= world.fail_creation_at:
                raise TikTokNetworkError("tiktok: provider tiktok_us gave no proxy lease.") from pool.NoProxyLeaseError(
                    "tiktok: provider tiktok_us gave no proxy lease."
                )
            self._index = world.clients_made
            world.clients_made += 1
            world.android_flags.append(android)
            self._device_id = f"device-{self._index}"

        def warm_session(self):
            world.warmed += 1

        def list_comments(self, video_id, cursor=0, count=50, video_url=""):
            world.cursors_requested.append((self._index, cursor))
            handler = world.handlers[min(self._index, len(world.handlers) - 1)]
            return handler(cursor)

        def list_replies(self, **kwargs):
            return {"comments": [{"comment_id": f"reply-of-{kwargs['comment_id']}"}], "has_more": 0}

    return _Client


def _page(ids, total=1000, cursor=None, has_more=0, reply_count=0):
    return {
        "status_code": 0,
        "has_more": has_more,
        "total": total,
        "cursor": cursor,
        "comments": [{"comment_id": comment_id, "reply_count": reply_count} for comment_id in ids],
    }


def _settings(max_segments=0, android=False):
    values = {
        "tiktok_comment_max_segments": max_segments,
        "tiktok_comments_android_mode": android,
        "tiktok_comments_max_attempts": 8,
    }
    return lambda key: values[key]


def _spider(monkeypatch, world, max_segments, android=False):
    monkeypatch.setattr(mod, "TikTokCommentClient", _make_client_class(world))
    monkeypatch.setattr(mod, "extract_comments", lambda data, parent_comment_id=None: data.get("comments", []))
    monkeypatch.setattr(mod, "TikTokCommentItem", lambda **kw: kw)
    monkeypatch.setattr(mod, "get_setting", _settings(max_segments, android))
    spider = mod.TikTokCommentsSpider(video_id="v1", video_url="https://www.tiktok.com/@a/video/v1", dedupe="false")
    spider._kafka = _Kafka()
    return spider


async def _collect(spider):
    return [item async for item in spider._crawl_with_fresh_identity()]


def test_segments_disabled_when_setting_is_zero(monkeypatch):
    world = _World([lambda cursor: _page(["a", "b"], cursor=2)])
    spider = _spider(monkeypatch, world, max_segments=0)

    items = asyncio.run(_collect(spider))

    assert [item["comment_id"] for item in items] == ["a", "b"]
    assert world.clients_made == 1
    assert spider._segments_run == 0


def test_segment_starts_after_last_cursor_with_new_identity_and_dedups(monkeypatch):
    def first_walk(cursor):
        return _page(["a", "b"], cursor=40)

    def segment_walk(cursor):
        # "b" đã có ở lượt đầu nên không được tính lại; "c" là mới
        return _page(["b", "c"], cursor=cursor + 10)

    world = _World([first_walk, segment_walk])
    spider = _spider(monkeypatch, world, max_segments=1)

    items = asyncio.run(_collect(spider))

    assert [item["comment_id"] for item in items] == ["a", "b", "c"]
    # lượt đầu cursor 0; đoạn 1 bằng danh tính mới, bắt đầu ở 40 + count*4
    assert world.cursors_requested[0] == (0, 0)
    assert world.cursors_requested[1] == (1, 40 + spider.count * mod.SEGMENT_SKIP_PAGES)
    assert world.clients_made == 2
    assert world.warmed == 2  # đường web: mỗi client đều warm_session
    assert spider._segments_run == 1
    assert len(spider._run_comment_ids) == 3


def test_stops_after_one_empty_segment(monkeypatch):
    world = _World([lambda cursor: _page(["a"], cursor=10), lambda cursor: _page(["a"], cursor=cursor)])
    spider = _spider(monkeypatch, world, max_segments=10)

    items = asyncio.run(_collect(spider))

    assert [item["comment_id"] for item in items] == ["a"]
    assert mod.MAX_EMPTY_SEGMENTS_IN_A_ROW == 1
    assert spider._segments_run == 1
    assert world.clients_made == 2


def test_respects_max_segments(monkeypatch):
    counter = {"n": 0}

    def always_new(cursor):
        counter["n"] += 1
        return _page([f"c{counter['n']}"], cursor=cursor + 1)

    world = _World([always_new])
    spider = _spider(monkeypatch, world, max_segments=2)

    asyncio.run(_collect(spider))

    assert spider._segments_run == 2
    assert world.clients_made == 3  # lượt đầu + 2 đoạn


def test_no_segment_when_first_walk_hit_max_pages(monkeypatch):
    # has_more luôn bật và cursor luôn tiến: lượt đầu dừng vì hết max_pages, không phải vì hết comment
    counter = {"n": 0}

    def endless(cursor):
        counter["n"] += 1
        return _page([f"c{counter['n']}"], cursor=cursor + 50, has_more=1)

    world = _World([endless])
    spider = _spider(monkeypatch, world, max_segments=4)
    spider.max_pages = 2

    asyncio.run(_collect(spider))

    assert spider._walk_hit_page_limit is True
    assert world.clients_made == 1
    assert spider._segments_run == 0


def test_segments_share_a_page_budget_of_max_pages(monkeypatch):
    counter = {"n": 0}

    def first_walk(cursor):
        return _page(["a"], cursor=1)

    def endless(cursor):
        counter["n"] += 1
        return _page([f"c{counter['n']}"], cursor=cursor + 50, has_more=1)

    world = _World([first_walk, endless])
    spider = _spider(monkeypatch, world, max_segments=4)
    spider.max_pages = 3

    asyncio.run(_collect(spider))

    segment_pages = [entry for entry in world.cursors_requested if entry[0] >= 1]
    assert len(segment_pages) == 3  # đoạn 1 dùng hết ngân sách max_pages, không mở đoạn 2
    assert spider._segments_run == 1


def test_no_segment_when_collected_is_at_least_90_percent_of_total(monkeypatch):
    ids = [f"c{i}" for i in range(9)]
    world = _World([lambda cursor: _page(ids, total=10, cursor=9)])
    spider = _spider(monkeypatch, world, max_segments=4)

    asyncio.run(_collect(spider))

    assert world.clients_made == 1
    assert spider._coverage_percent() == 90.0


def test_replies_count_toward_collected_like_total(monkeypatch):
    # total=2 = 1 comment cấp một + 1 reply (TikTok đếm total gồm cả reply)
    world = _World([lambda cursor: _page(["a"], total=2, cursor=1, reply_count=1)])
    spider = _spider(monkeypatch, world, max_segments=4)

    items = asyncio.run(_collect(spider))

    assert sorted(item["comment_id"] for item in items) == ["a", "reply-of-a"]
    assert spider._collected_count() == 2
    assert spider._coverage_percent() == 100.0
    assert world.clients_made == 1


def test_no_segment_when_total_is_unknown(monkeypatch):
    world = _World([lambda cursor: _page(["a"], total=0, cursor=1)])
    spider = _spider(monkeypatch, world, max_segments=4)

    asyncio.run(_collect(spider))

    assert world.clients_made == 1


def test_failing_segment_keeps_earlier_comments(monkeypatch):
    def blocked(cursor):
        raise TikTokBlockedError("TikTok returned an empty response (status=200)")

    world = _World([lambda cursor: _page(["a", "b"], cursor=2), blocked])
    spider = _spider(monkeypatch, world, max_segments=4)

    items = asyncio.run(_collect(spider))  # không raise

    assert [item["comment_id"] for item in items] == ["a", "b"]
    assert world.clients_made == 2  # dừng ngay sau đoạn lỗi, không mở thêm đoạn
    assert spider._coverage_percent() == 0.2


def test_segment_without_proxy_lease_stops_segmenting_without_exit(monkeypatch):
    world = _World([lambda cursor: _page(["a", "b"], cursor=2)], fail_creation_at=1)
    spider = _spider(monkeypatch, world, max_segments=4)

    items = asyncio.run(_collect(spider))  # không SystemExit

    assert [item["comment_id"] for item in items] == ["a", "b"]
    assert spider._segments_run == 1  # lease hỏng vẫn được tính là một đoạn đã thử


def test_first_walk_without_proxy_lease_still_exits_with_requeue_code(monkeypatch):
    world = _World([lambda cursor: _page(["a"], cursor=1)], fail_creation_at=0)
    spider = _spider(monkeypatch, world, max_segments=4)
    monkeypatch.setattr(mod, "get_setting", _settings(4, False))

    async def run():
        return [item async for item in spider.start()]

    with pytest.raises(SystemExit) as exit_info:
        asyncio.run(run())

    assert exit_info.value.code == PROXY_EXHAUSTED_EXIT_CODE


def test_segment_setting_with_bad_value_means_disabled(monkeypatch):
    world = _World([lambda cursor: _page(["a"], cursor=1)])
    spider = _spider(monkeypatch, world, max_segments=0)
    monkeypatch.setattr(mod, "get_setting", lambda key: None if key == "tiktok_comment_max_segments" else False)

    asyncio.run(_collect(spider))

    assert world.clients_made == 1


def test_coverage_is_logged_with_collected_and_total(monkeypatch):
    world = _World(
        [lambda cursor: _page(["a", "b", "c"], total=6, cursor=3), lambda cursor: _page([], total=6, cursor=cursor)]
    )
    spider = _spider(monkeypatch, world, max_segments=1)
    logged = []
    monkeypatch.setattr(mod.logger, "info", lambda event, **fields: logged.append((event, fields)))

    async def run():
        return [item async for item in spider.start()]

    items = asyncio.run(run())

    assert len(items) == 3
    coverage = [fields for event, fields in logged if event == "tiktok_comments_coverage"]
    assert len(coverage) == 1
    assert coverage[0]["collected"] == 3
    assert coverage[0]["reported_total"] == 6
    assert coverage[0]["coverage_percent"] == 50.0
    assert coverage[0]["segments"] == 1
