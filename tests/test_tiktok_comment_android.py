"""Chế độ Android của comment TikTok: tham số/header dựng đúng, không GET trang chủ, fallback về web khi bị chặn."""

import asyncio
from urllib.parse import parse_qs, urlparse

import pytest

from social_crawler.constants.tiktok import (
    ANDROID_IMPERSONATE_TARGET,
    ANDROID_UA,
    CURL_CFFI_IMPERSONATE_TARGET,
    CURL_CFFI_UA,
)
from social_crawler.spiders.tiktok import client as tiktok_client
from social_crawler.spiders.tiktok.client import TikTokBlockedError
from social_crawler.spiders.tiktok.comment_client import TikTokCommentClient
from social_crawler.spiders.tiktok.features.comments import comments as mod
from tests.test_tiktok_comment_segments import _Kafka, _make_client_class, _page, _settings, _World


class _StubCache:
    def __getattr__(self, name):
        return lambda *args, **kwargs: None


class _FakeResponse:
    status_code = 200
    cookies: dict = {}  # noqa: RUF012
    content = b"{}"

    def json(self):
        return {"status_code": 0, "comments": []}


class _FakeSession:
    instances: list = []  # noqa: RUF012

    def __init__(self, impersonate=None, proxies=None):
        self.impersonate = impersonate
        self.calls = []
        self.cookies = {}
        type(self).instances.append(self)

    def get(self, url, headers=None, cookies=None, timeout=None):
        self.calls.append((url, headers))
        return _FakeResponse()


@pytest.fixture
def fake_session(monkeypatch):
    _FakeSession.instances = []
    monkeypatch.setattr(tiktok_client.curl_requests, "Session", _FakeSession)
    monkeypatch.setattr(tiktok_client, "get_setting", lambda key: "tiktok_us")
    monkeypatch.setattr(
        tiktok_client.proxy_provider,
        "lease_proxy",
        lambda key: {"host": "127.0.0.1", "port": 1, "username": "u", "password": "p"},
    )
    return _FakeSession


def _query(url):
    return {key: values[0] for key, values in parse_qs(urlparse(url).query, keep_blank_values=True).items()}


def test_android_list_comments_builds_params_and_headers(fake_session):
    client = TikTokCommentClient(redis_cache=_StubCache(), synthetic=True, android=True)

    client.list_comments("123", cursor=40, count=50, video_url="https://www.tiktok.com/@a/video/123")

    session = fake_session.instances[0]
    assert session.impersonate == ANDROID_IMPERSONATE_TARGET
    assert len(session.calls) == 1  # không GET trang chủ để lấy cookie, không warm-up
    url, headers = session.calls[0]
    assert headers["user-agent"] == ANDROID_UA
    assert headers["referer"] == "https://www.tiktok.com/@a/video/123"
    query = _query(url)
    assert url.startswith("https://www.tiktok.com/api/comment/list/?")
    assert query["aid"] == "1233"
    assert query["device_platform"] == "android"
    assert query["version_code"] == "290000"
    assert query["aweme_id"] == "123"
    assert query["item_id"] == "123"
    assert query["count"] == "50"
    assert query["cursor"] == "40"
    assert query["user_is_login"] == "false"
    assert "comment_id" not in query
    assert len(query["msToken"]) == 107
    assert "X-Gnarly" in query
    assert "X-Dynosaur" in query


def test_android_list_replies_carries_comment_id(fake_session):
    client = TikTokCommentClient(redis_cache=_StubCache(), synthetic=True, android=True)

    client.list_replies(comment_id="999", item_id="123", cursor=0, count=20)

    url, headers = fake_session.instances[0].calls[0]
    query = _query(url)
    assert url.startswith("https://www.tiktok.com/api/comment/list/reply/?")
    assert query["comment_id"] == "999"
    assert query["item_id"] == "123"
    assert query["device_platform"] == "android"
    assert headers["user-agent"] == ANDROID_UA


def test_web_mode_unchanged(fake_session):
    client = TikTokCommentClient(redis_cache=_StubCache(), synthetic=True)

    client.list_comments("123", cursor=0, count=50, video_url="https://www.tiktok.com/@a/video/123")

    session = fake_session.instances[0]
    assert session.impersonate == CURL_CFFI_IMPERSONATE_TARGET
    assert len(session.calls) == 2  # GET trang chủ lấy cookie, rồi comment/list
    assert session.calls[0][0] == "https://www.tiktok.com/"
    url, headers = session.calls[1]
    assert headers["user-agent"] == CURL_CFFI_UA
    query = _query(url)
    assert query["aid"] == "1988"
    assert query["device_platform"] == "web_pc"


def _spider(monkeypatch, world, android):
    monkeypatch.setattr(mod, "TikTokCommentClient", _make_client_class(world))
    monkeypatch.setattr(mod, "extract_comments", lambda data, parent_comment_id=None: data.get("comments", []))
    monkeypatch.setattr(mod, "TikTokCommentItem", lambda **kw: kw)
    monkeypatch.setattr(mod, "get_setting", _settings(max_segments=1, android=android))
    spider = mod.TikTokCommentsSpider(video_id="v1", video_url="https://www.tiktok.com/@a/video/v1", dedupe="false")
    spider._kafka = _Kafka()
    return spider


async def _collect(spider):
    return [item async for item in spider._crawl_with_fresh_identity()]


def test_android_mode_skips_warm_session(monkeypatch):
    world = _World([lambda cursor: _page(["a"], total=1, cursor=1)])
    spider = _spider(monkeypatch, world, android=True)

    asyncio.run(_collect(spider))

    assert world.android_flags == [True]
    assert world.warmed == 0


@pytest.mark.parametrize("message", ["TikTok returned an empty response (status=403)", "non-JSON body status=403"])
def test_android_blocked_on_first_page_falls_back_to_web(monkeypatch, message):
    def blocked(cursor):
        raise TikTokBlockedError(message)

    world = _World([blocked, lambda cursor: _page(["a", "b"], total=2, cursor=2)])
    spider = _spider(monkeypatch, world, android=True)

    items = asyncio.run(_collect(spider))

    assert [item["comment_id"] for item in items] == ["a", "b"]
    assert world.android_flags == [True, False]  # client Android trước, rồi client web
    assert world.warmed == 1  # chỉ client web được warm_session
    assert spider._android_failed is True
    assert spider._android_active is False


def test_android_status_code_error_on_first_page_falls_back_to_web(monkeypatch):
    def soft_blocked(cursor):
        return {"status_code": 9, "comments": [], "has_more": 0}

    world = _World([soft_blocked, lambda cursor: _page(["a"], total=1, cursor=1)])
    spider = _spider(monkeypatch, world, android=True)

    items = asyncio.run(_collect(spider))

    assert [item["comment_id"] for item in items] == ["a"]
    assert world.android_flags == [True, False]


def test_segments_follow_the_web_decision_after_fallback(monkeypatch):
    def blocked(cursor):
        raise TikTokBlockedError("TikTok returned an empty response (status=403)")

    world = _World(
        [blocked, lambda cursor: _page(["a"], total=100, cursor=1), lambda cursor: _page(["b"], total=100, cursor=1)]
    )
    spider = _spider(monkeypatch, world, android=True)

    asyncio.run(_collect(spider))

    assert world.android_flags == [True, False, False]


def test_android_block_after_comments_collected_is_not_a_fallback(monkeypatch):
    calls = {"n": 0}

    def first_ok_then_blocked(cursor):
        calls["n"] += 1
        if calls["n"] == 1:
            return _page(["a"], total=100, cursor=50, has_more=1)
        raise TikTokBlockedError("TikTok returned an empty response (status=200)")

    world = _World([first_ok_then_blocked])
    spider = _spider(monkeypatch, world, android=True)

    with pytest.raises(TikTokBlockedError):
        asyncio.run(_collect(spider))

    assert world.android_flags == [True]


def test_android_mode_off_uses_web_with_warm_session(monkeypatch):
    world = _World([lambda cursor: _page(["a"], total=1, cursor=1)])
    spider = _spider(monkeypatch, world, android=False)

    asyncio.run(_collect(spider))

    assert world.android_flags == [False]
    assert world.warmed == 1
    assert spider._android_failed is False


def test_android_empty_first_page_with_positive_total_falls_back_to_web(monkeypatch):
    soft_block = {"status_code": 0, "comments": [], "has_more": 0, "total": 1}
    world = _World([lambda cursor: soft_block, lambda cursor: _page(["a"], total=1, cursor=1)])
    spider = _spider(monkeypatch, world, android=True)

    items = asyncio.run(_collect(spider))

    assert [item["comment_id"] for item in items] == ["a"]
    assert world.android_flags == [True, False]


def test_android_response_missing_fields_falls_back_to_web(monkeypatch):
    world = _World([lambda cursor: {}, lambda cursor: _page(["a"], total=1, cursor=1)])
    spider = _spider(monkeypatch, world, android=True)

    asyncio.run(_collect(spider))

    assert world.android_flags == [True, False]


def test_android_video_with_no_comments_is_not_a_block(monkeypatch):
    empty = {"status_code": 0, "comments": [], "has_more": 0, "total": 0}
    world = _World([lambda cursor: empty])
    spider = _spider(monkeypatch, world, android=True)

    items = asyncio.run(_collect(spider))

    assert items == []
    assert world.android_flags == [True]


def test_next_attempt_uses_web_after_android_block_with_comments_collected(monkeypatch):
    calls = {"n": 0}

    def first_ok_then_blocked(cursor):
        calls["n"] += 1
        if calls["n"] == 1:
            return _page(["a"], total=100, cursor=50, has_more=1)
        raise TikTokBlockedError("TikTok returned an empty response (status=200)")

    world = _World([first_ok_then_blocked, lambda cursor: _page(["a", "b"], total=2, cursor=2)])
    spider = _spider(monkeypatch, world, android=True)

    async def run():
        return [item async for item in spider.start()]

    asyncio.run(run())

    assert world.android_flags == [True, False]  # lần thử 2 đi đường web, không lặp lại Android
    assert spider._android_failed is True


def test_android_reply_retry_reuses_the_current_client(monkeypatch):
    world = _World([lambda cursor: _page(["a"], total=1, cursor=1, reply_count=1)])
    client_class = _make_client_class(world)
    attempts = {"n": 0}

    def flaky_replies(self, **kwargs):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise TikTokBlockedError("empty")
        return {"comments": [{"comment_id": "r1"}], "has_more": 0}

    client_class.list_replies = flaky_replies
    spider = _spider(monkeypatch, world, android=True)
    monkeypatch.setattr(mod, "TikTokCommentClient", client_class)

    items = asyncio.run(_collect(spider))

    assert sorted(item["comment_id"] for item in items) == ["a", "r1"]
    assert world.clients_made == 1  # thử lại reply không mở client (không lease proxy) mới
