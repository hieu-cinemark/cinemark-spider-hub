"""Lane TikTok không xin được cổng proxy: mọi spider thoát PROXY_EXHAUSTED_EXIT_CODE (xếp lại job), không báo Telegram."""

from __future__ import annotations

import asyncio

import pytest

from social_crawler.constants.tiktok import PROXY_EXHAUSTED_EXIT_CODE
from social_crawler.spiders.tiktok import client as tiktok_client
from social_crawler.spiders.tiktok.features.channel_videos import search as channel_module
from social_crawler.spiders.tiktok.features.comments import comments as comments_module
from social_crawler.spiders.tiktok.features.hashtag_search import search as hashtag_module
from social_crawler.spiders.tiktok.features.search import search as keyword_module


class StubKafka:
    async def start(self):
        return None

    async def stop(self):
        return None


class StubCache:
    def __getattr__(self, name):
        return lambda *args, **kwargs: None


@pytest.fixture(autouse=True)
def _no_lease(monkeypatch):
    monkeypatch.setattr(tiktok_client, "RedisCache", lambda: StubCache())
    monkeypatch.setattr(tiktok_client, "get_setting", lambda key: "tiktok_us")
    monkeypatch.setattr(tiktok_client.proxy_provider, "lease_proxy", lambda key: None)
    monkeypatch.setattr(tiktok_client, "_provider_configured", lambda key: True)
    for module in (hashtag_module, comments_module, channel_module):
        monkeypatch.setattr(module, "get_setting", lambda key: 3)
    for module in (hashtag_module, comments_module):
        monkeypatch.setattr(module, "enable_dedupe_cache", lambda log: None)


@pytest.fixture
def no_telegram(monkeypatch):
    """Ghi lại mọi log có gửi Telegram (telegram=True hoặc mức error/warning) của các module spider."""
    sent = []

    def spy(module):
        for level in ("error", "warning"):
            monkeypatch.setattr(
                module.logger, level, lambda event, *a, _level=level, **kw: sent.append((_level, event))
            )
        original_info = module.logger.info
        monkeypatch.setattr(
            module.logger,
            "info",
            lambda event, *a, **kw: (
                sent.append(("info+telegram", event)) if kw.get("telegram") else None,
                original_info(event, *a, **kw),
            )[1],
        )

    for module in (hashtag_module, comments_module, channel_module, keyword_module):
        spy(module)
    return sent


def _run(spider) -> int:
    async def scenario():
        async for _ in spider.start():
            pass

    with pytest.raises(SystemExit) as caught:
        asyncio.run(scenario())
    return caught.value.code


def test_hashtag_spider_requeues_without_telegram(no_telegram):
    spider = hashtag_module.TikTokHashtagSearchSpider(hashtag="movie")
    spider._kafka = StubKafka()
    assert _run(spider) == PROXY_EXHAUSTED_EXIT_CODE
    assert no_telegram == []


def test_keyword_spider_requeues_without_telegram(monkeypatch, no_telegram):
    monkeypatch.setattr(keyword_module, "RedisCache", lambda: StubCache())
    monkeypatch.setattr(keyword_module.search_pause, "is_paused", lambda cache: False)
    monkeypatch.setattr(keyword_module.search_pause, "claim_slot", lambda cache: True)
    spider = keyword_module.TikTokKeywordSearchSpider(keyword="movie")
    spider._kafka = StubKafka()
    assert _run(spider) == PROXY_EXHAUSTED_EXIT_CODE
    assert no_telegram == []


def test_comments_spider_requeues_without_telegram(no_telegram):
    spider = comments_module.TikTokCommentsSpider(video_id="1", video_url="https://www.tiktok.com/@a/video/1")
    spider._kafka = StubKafka()
    assert _run(spider) == PROXY_EXHAUSTED_EXIT_CODE
    assert no_telegram == []


def test_channel_spider_requeues_without_telegram(no_telegram):
    spider = channel_module.TikTokChannelVideosSpider(username="someone")
    assert _run(spider) == PROXY_EXHAUSTED_EXIT_CODE
    assert no_telegram == []
