"""Lane TikTok không xin được cổng proxy: mọi spider thoát PROXY_EXHAUSTED_EXIT_CODE (xếp lại job), không báo Telegram."""

from __future__ import annotations

import asyncio

import pytest

from social_crawler.constants.tiktok import PROXY_EXHAUSTED_EXIT_CODE
from social_crawler.spiders.tiktok import client as tiktok_client
from social_crawler.spiders.tiktok.features.channel_videos import search as channel_module
from social_crawler.spiders.tiktok.features.comments import comments as comments_module
from social_crawler.spiders.tiktok.features.hashtag_search import search as hashtag_module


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
    # Đường TÀI KHOẢN tra pool trong DB trước đường khách (xem _crawl_with_best_identity); test này chỉ
    # quan tâm chuyện lane không xin được cổng nên không được chạm D1. "Không có tài khoản nào" là đúng
    # hoàn cảnh cần dựng: spider phải đi tiếp sang đường khách rồi mới requeue vì hết cổng.
    from social_crawler.runtime import pool as tiktok_pool
    from social_crawler.spiders.tiktok.auth import accounts as tiktok_accounts

    monkeypatch.setattr(tiktok_accounts, "get_accounts", lambda platform: [])
    monkeypatch.setattr(tiktok_accounts, "list_enabled_accounts", lambda *a, **k: [])
    monkeypatch.setattr(tiktok_pool, "has_enabled_accounts", lambda platform: False)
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

    for module in (hashtag_module, comments_module, channel_module):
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


def test_comments_spider_requeues_without_telegram(no_telegram):
    spider = comments_module.TikTokCommentsSpider(video_id="1", video_url="https://www.tiktok.com/@a/video/1")
    spider._kafka = StubKafka()
    assert _run(spider) == PROXY_EXHAUSTED_EXIT_CODE
    assert no_telegram == []


def test_channel_spider_requeues_without_telegram(no_telegram):
    spider = channel_module.TikTokChannelVideosSpider(username="someone")
    assert _run(spider) == PROXY_EXHAUSTED_EXIT_CODE
    assert no_telegram == []
