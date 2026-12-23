"""Chuỗi nguồn danh tính của spider hashtag: tài khoản -> làm mới -> khách, để KHÔNG BAO GIỜ trả về rỗng.

Đo thật 16/12/2026 trên #phimviet (10 trang):

    | nguồn danh tính                  | video lấy được   |
    |----------------------------------|------------------|
    | tài khoản đăng nhập trong pool   | 250-265          |
    | khách synthetic, lần tốt nhất    | 199              |
    | khách synthetic, lần kém nhất    | 117              |

Nên thứ tự phải là tài khoản trước (nhiều dữ liệu hơn hẳn), nhưng không được DỪNG ở đó: đo cùng ngày, một
lần "rỗng" bằng tài khoản hầu như luôn là danh tính đã cũ, và đường khách vẫn lấy được 30 video/trang khi tài
khoản hỏng (4/4 lần thành công). Mục tiêu của spider là luôn có dữ liệu, nên tài khoản chỉ là ưu tiên chứ
không phải điều kiện duy nhất.

Test ở đây chốt thứ tự đó và chốt rằng `hashtag_no_new_videos` (hết bài thật) KHÔNG đốt thêm lượt danh tính.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from social_crawler.spiders.tiktok.client import TikTokBlockedError, TikTokNetworkError
from social_crawler.spiders.tiktok.features.hashtag_search import search as hashtag_module


class _StubKafka:
    async def start(self):
        return None

    async def stop(self):
        return None


def _spider(monkeypatch, **settings: Any) -> hashtag_module.TikTokHashtagSearchSpider:
    """Spider với cấu hình cào giả - chỉ đo phần CHỌN NGUỒN danh tính, không gọi TikTok."""
    defaults = {
        "tiktok_hashtag_max_attempts": 4,
        "tiktok_use_logged_in_account": True,
        "tiktok_guest_fallback_enabled": True,
        "tiktok_probe_requests": 0,
    }
    defaults.update(settings)
    monkeypatch.setattr(hashtag_module, "get_setting", lambda key: defaults.get(key, 0))
    monkeypatch.setattr(hashtag_module, "get_setting_or", lambda key, default: defaults.get(key, default))
    spider = hashtag_module.TikTokHashtagSearchSpider(hashtag="phimviet", count=30, max_pages=2, dedupe="false")
    spider._kafka = _StubKafka()
    return spider


def _run(spider) -> list:
    items = []

    async def scenario():
        async for item in spider.start():
            items.append(item)

    asyncio.run(scenario())
    return items


def _fake_videos(count: int):
    for index in range(count):
        yield {"video_id": str(index), "desc": f"video {index}"}


@pytest.fixture
def no_publish(monkeypatch):
    """`_publish_page` không đi qua Kafka - chỉ đếm video đã crawl được."""
    counter = {"published": 0}

    async def publish(self, videos):
        for video in videos:
            counter["published"] += 1
            yield video

    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_publish_page", publish)
    return counter


def test_healthy_account_is_used_and_guest_never_called(monkeypatch, no_publish):
    """Tài khoản chạy tốt: dùng nó, KHÔNG được đốt một danh tính khách vô ích (khách yếu hơn rõ rệt)."""
    calls = {"account": 0, "guest": 0}

    async def account(self):
        calls["account"] += 1
        return
        yield  # pragma: no cover

    async def guest(self):
        calls["guest"] += 1
        return
        yield  # pragma: no cover

    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_account", account)
    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_fresh_account", guest)

    spider = _spider(monkeypatch)
    _run(spider)

    assert calls["account"] == 1
    assert calls["guest"] == 0, "khách chỉ là lưới an toàn, không được gọi khi tài khoản đã ra dữ liệu"


def test_broken_account_falls_back_to_guest(monkeypatch, no_publish):
    """Tài khoản hỏng hoàn toàn (rỗng mọi lần): phải chuyển sang khách thay vì trả về 0 video."""
    calls = {"account": 0, "guest": 0}

    async def account(self):
        calls["account"] += 1
        raise TikTokBlockedError("stale identity")
        yield  # pragma: no cover

    async def guest(self):
        calls["guest"] += 1
        for video in _fake_videos(3):
            yield video

    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_account", account)
    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_fresh_account", guest)

    spider = _spider(monkeypatch)
    items = _run(spider)

    assert calls["account"] == hashtag_module.ACCOUNT_ATTEMPTS, "phải thử lại tài khoản đủ số lần trước khi bỏ"
    assert calls["guest"] == 1
    assert len(items) == 3


def test_account_is_retried_with_a_fresh_identity_before_guest(monkeypatch, no_publish):
    """Rỗng lần đầu KHÔNG được nhảy ngay sang khách: mỗi lần thử đã là một danh tính mới, nên lần hai có thể
    đã chạy được - chuyển khách sớm chỉ đánh đổi lấy ít dữ liệu hơn."""
    calls = {"account": 0, "guest": 0}

    async def account(self):
        calls["account"] += 1
        if calls["account"] == 1:
            raise TikTokBlockedError("first identity was stale")
        for video in _fake_videos(2):
            yield video

    async def guest(self):
        calls["guest"] += 1
        return
        yield  # pragma: no cover

    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_account", account)
    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_fresh_account", guest)

    spider = _spider(monkeypatch)
    items = _run(spider)

    assert calls["account"] == 2
    assert calls["guest"] == 0
    assert len(items) == 2


def test_no_logged_in_account_goes_straight_to_guest(monkeypatch, no_publish):
    """Pool không có dòng tiktok đăng nhập nào: đi thẳng đường khách, không phải lỗi vận hành."""
    calls = {"guest": 0}

    async def account(self):
        raise RuntimeError("No enabled logged-in tiktok account (cookie needs sessionid)")
        yield  # pragma: no cover

    async def guest(self):
        calls["guest"] += 1
        for video in _fake_videos(4):
            yield video

    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_account", account)
    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_fresh_account", guest)

    spider = _spider(monkeypatch)
    items = _run(spider)

    assert calls["guest"] == 1
    assert len(items) == 4


def test_no_new_videos_stops_instead_of_burning_identities(monkeypatch, no_publish):
    """Chạy được nhưng không có video MỚI (hashtag hết bài / toàn bài đã thấy): đổi danh tính không giúp gì,
    phải dừng chứ không thử tiếp cho hết lượt."""
    calls = {"account": 0}

    async def account(self):
        calls["account"] += 1
        return
        yield  # pragma: no cover

    async def guest(self):
        raise AssertionError("không được gọi khách khi chỉ là hết bài mới")

    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_account", account)
    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_fresh_account", guest)

    spider = _spider(monkeypatch)
    items = _run(spider)

    assert items == []
    assert calls["account"] == 1, "một lần là đủ để biết hashtag không còn bài mới"


def test_guest_fallback_can_be_disabled(monkeypatch, no_publish):
    """Tắt chuyển khách: tài khoản hỏng là dừng luôn (giữ đường lui cho lúc cần tránh khách)."""

    async def account(self):
        raise TikTokBlockedError("stale identity")
        yield  # pragma: no cover

    async def guest(self):
        raise AssertionError("khách đã bị tắt trong cấu hình")
        yield  # pragma: no cover - async generator để `async for` nhận được, không phải coroutine

    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_account", account)
    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_fresh_account", guest)

    spider = _spider(monkeypatch, tiktok_guest_fallback_enabled=False)
    with pytest.raises(SystemExit):
        _run(spider)


def test_account_can_be_skipped_entirely(monkeypatch, no_publish):
    """Tắt dùng tài khoản: đi thẳng khách (khi muốn tránh đụng tài khoản thật)."""
    calls = {"guest": 0}

    async def account(self):
        raise AssertionError("tài khoản đã bị tắt trong cấu hình")
        yield  # pragma: no cover - async generator để `async for` nhận được, không phải coroutine

    async def guest(self):
        calls["guest"] += 1
        for video in _fake_videos(2):
            yield video

    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_account", account)
    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_fresh_account", guest)

    spider = _spider(monkeypatch, tiktok_use_logged_in_account=False)
    items = _run(spider)

    assert calls["guest"] == 1
    assert len(items) == 2


def test_network_error_is_not_swallowed_as_stale_identity(monkeypatch, no_publish):
    """Lỗi mạng không được coi là "tài khoản cũ" rồi lặng lẽ đổi danh tính - nó phải nổi lên cho start()."""

    async def account(self):
        raise TikTokNetworkError("proxy down") from None
        yield  # pragma: no cover

    async def guest(self):
        raise AssertionError("lỗi mạng không phải lý do để đổi danh tính")
        yield  # pragma: no cover - async generator để `async for` nhận được, không phải coroutine

    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_account", account)
    monkeypatch.setattr(hashtag_module.TikTokHashtagSearchSpider, "_crawl_with_fresh_account", guest)

    spider = _spider(monkeypatch)
    with pytest.raises(SystemExit):
        _run(spider)
