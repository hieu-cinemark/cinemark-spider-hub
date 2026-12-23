"""YouTube dùng structlog như phần còn lại: các nhánh dự phòng có ghi log kèm trường key=value không được nổ TypeError."""

import asyncio

from social_crawler.spiders.youtube import client
from social_crawler.spiders.youtube.comment import comment


def test_homepage_read_failure_logs_without_raising(monkeypatch):
    def broken_client(*args, **kwargs):
        raise RuntimeError("proxy chết")

    monkeypatch.setattr(client, "create_httpx_client", broken_client)

    asyncio.run(client._scrape_homepage())


class _FakeResponse:
    def raise_for_status(self):
        return None

    def json(self):
        return {}


class _FakeClient:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def post(self, *args, **kwargs):
        return _FakeResponse()


def test_missing_comment_token_logs_without_raising(monkeypatch):
    async def fake_api_key(proxy=None):
        return ""

    monkeypatch.setattr(comment, "get_youtube_api_key", fake_api_key)
    monkeypatch.setattr(comment, "create_httpx_client", lambda proxy=None: _FakeClient())

    result = asyncio.run(comment.get_video_comments("abc123", sort="top"))

    assert result == []
