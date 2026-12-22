"""graphql_client.page_feed: lọc bài theo ngày phía Facebook bằng afterTime/beforeTime (30/10/2026, ý từ rewindfb). Khôi phục 22/12/2026."""

from social_crawler.spiders.facebook.auth.graphql_client import FacebookGraphQLClient


def _client(friendly_name):
    client = FacebookGraphQLClient.__new__(FacebookGraphQLClient)
    recipe = {"doc_id": "1", "fb_api_req_friendly_name": friendly_name, "variables_template": {"id": "x", "count": 3}}
    client._get_page_feed_cache = lambda: {"pagination": recipe}
    sent = {}
    client._run = lambda **kwargs: sent.update(kwargs) or {}
    return client, sent


def test_time_filter_added_for_refetch_query():
    client, sent = _client("ProfileCometTimelineFeedRefetchQuery")
    client.page_feed("123", None, after_ts=1_700_000_000.5, before_ts=1_700_100_000)
    assert sent["template"]["afterTime"] == 1_700_000_000
    assert sent["template"]["beforeTime"] == 1_700_100_000
    assert sent["template"]["omitPinnedPost"] is True
    assert sent["overrides"]["id"] == "123"


def test_time_filter_skipped_for_other_queries():
    client, sent = _client("CometModernPageFeedPaginationQuery")
    client.page_feed("123", None, after_ts=1_700_000_000)
    assert "afterTime" not in sent["template"]


def test_no_filter_by_default():
    client, sent = _client("ProfileCometTimelineFeedRefetchQuery")
    client.page_feed("123")
    assert "afterTime" not in sent["template"]


def test_page_feed_recipe_can_be_built_from_library_template():
    """Công thức bảng tin dựng được từ mẫu thư viện (đường ensure_recipe), để bắt lại sau khi Facebook đổi biến."""
    from social_crawler.spiders.facebook.auth import sdk_fallback

    assert "page_feed" in sdk_fallback.FEATURE_KEYS
    template_class = sdk_fallback.templates()["page_feed"]
    assert template_class.OPERATION_NAME.startswith("ProfileCometTimelineFeedRefetchQuery")


def test_spider_retries_without_date_filter_when_rejected(monkeypatch):
    """Facebook từ chối biến lọc ngày (GraphQLSchemaError/ResponseError): trang 1 thử lại đúng một lần không lọc; đường dedupe=false
    (đường bài booking) vẫn có after_ts nên cũng đi qua nhánh này."""
    import asyncio

    from social_crawler.spiders.common.comet_errors import GraphQLResponseError
    from social_crawler.spiders.facebook.features.page_feed import page_feed as module

    calls = []

    class FakeClient:
        def page_feed_supports_time_filter(self):
            return True

        def page_feed(self, page_id, cursor=None, after_ts=None):
            calls.append(after_ts)
            if after_ts is not None:
                raise GraphQLResponseError("bad variable")
            return {}

    monkeypatch.setattr(module, "extract_response", lambda response: ([], None))
    spider = module.FacebookPageFeedSpider(page_id="1", dedupe="false", dry_run="false", max_pages="1")
    spider._kafka = None

    async def run():
        async for _ in spider._crawl(FakeClient()):
            pass

    asyncio.run(run())

    assert calls[0] is not None
    assert calls[1] is None
    assert len(calls) == 2
