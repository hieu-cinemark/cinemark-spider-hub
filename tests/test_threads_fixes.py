"""Kiểm thử 8 bản sửa lỗi cào Threads (auth, GraphQL error, yield, hourly cap, doc_id, exit 75, nested limits, dead code)."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from social_crawler.constants.threads import PROFILE_DOC_ID, PROFILE_FRIENDLY_NAME
from social_crawler.db.proxy_settings import SettingsUnavailable
from social_crawler.runtime import pool
from social_crawler.spiders.common.comet_errors import (
    GraphQLDocumentError,
    GraphQLResponseError,
    GraphQLSchemaError,
    RequestBudgetExceeded,
)
from social_crawler.spiders.facebook.auth.graphql_client import FacebookGraphQLClient
from social_crawler.spiders.threads.auth import open_browser
from social_crawler.spiders.threads.auth.graphql_client import (
    CheckpointRequiredError,
    RateLimitedError,
    SessionExpiredError,
    ThreadsGraphQLClient,
)
from social_crawler.spiders.threads.features.comments import comments as comments_mod
from social_crawler.spiders.threads.features.profiles import profiles as profiles_mod
from social_crawler.spiders.threads.features.search import search as search_mod
from social_crawler.spiders.threads.public import client as public_client


def test_open_browser_unpacks_four_values(monkeypatch: pytest.MonkeyPatch) -> None:
    browser = MagicMock()
    context = MagicMock()
    context.storage_state.return_value = {"cookies": []}
    page = MagicMock()
    redis_cache = MagicMock()

    monkeypatch.setattr(open_browser, "RedisCache", lambda: redis_cache)
    monkeypatch.setattr(
        open_browser,
        "sync_playwright",
        lambda: MagicMock(__enter__=lambda s: MagicMock(), __exit__=lambda *a: False),
    )
    monkeypatch.setattr(
        open_browser,
        "_get_authenticated_context",
        lambda *a, **kw: (browser, context, page, "acc_1"),
    )
    monkeypatch.setattr("builtins.input", lambda: "")

    open_browser.main()

    page.goto.assert_called_once_with("https://www.threads.com/")
    redis_cache.set.assert_called_once()
    browser.close.assert_called_once()


def _make_threads_client(response_json: dict) -> ThreadsGraphQLClient:
    client = object.__new__(ThreadsGraphQLClient)
    client._account = "acc_1"
    client._redis = MagicMock()
    client._cache = {"cookies": {"csrftoken": "tok"}, "body_static": {"fb_dtsg": "dtsg", "lsd": "lsd"}}
    client._req_counter = 0
    client._session = MagicMock()
    client._session.cookies.get_dict.return_value = {}
    client._ensure_lease = lambda: None
    client._check_session_headers = lambda resp: None
    client._require_search_recipe = lambda: None
    client._headers = lambda friendly_name, lsd: {}
    client._persist_response_cookies = lambda: None
    client._post_with_retry = lambda **kw: SimpleNamespace(
        status_code=200, text=__import__("json").dumps(response_json)
    )
    return client


def test_threads_graphql_errors_raise_instead_of_silent_empty() -> None:
    doc_client = _make_threads_client({"errors": [{"message": "GraphQL document with id 12345 was not found"}]})
    with pytest.raises(GraphQLDocumentError):
        doc_client._run(
            doc_id="12345",
            friendly_name="BarcelonaSearchResultsRefetchableQuery",
            template={},
            template_source="test",
            overrides={},
        )

    schema_client = _make_threads_client({"errors": [{"message": "missing_required_variable_value"}]})
    with pytest.raises(GraphQLSchemaError):
        schema_client._run(
            doc_id="12345",
            friendly_name="BarcelonaSearchResultsRefetchableQuery",
            template={},
            template_source="test",
            overrides={},
        )

    other_client = _make_threads_client({"errors": [{"message": "Something broke"}], "data": None})
    with pytest.raises(GraphQLResponseError):
        other_client._run(
            doc_id="12345",
            friendly_name="BarcelonaSearchResultsRefetchableQuery",
            template={},
            template_source="test",
            overrides={},
        )


@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: SessionExpiredError("expired"),
        lambda: CheckpointRequiredError("checkpoint"),
        lambda: RateLimitedError("429"),
    ],
)
def test_threads_search_exits_75_and_saves_yield_on_session_or_rate_limit(
    monkeypatch: pytest.MonkeyPatch, exc_factory
) -> None:
    spider = search_mod.ThreadsSearchSpider(query="phim test", keyword_id="kw_1", dedupe="false")
    spider._kafka = MagicMock()
    spider._kafka.start = MagicMock(side_effect=lambda: asyncio.sleep(0))
    spider._kafka.stop = MagicMock(side_effect=lambda: asyncio.sleep(0))

    fake_client = MagicMock()
    monkeypatch.setattr(search_mod, "ThreadsGraphQLClient", lambda **kw: fake_client)

    async def _failing_crawl(_client):
        raise exc_factory()
        yield  # pragma: no cover

    monkeypatch.setattr(spider, "_crawl", _failing_crawl)
    saved = []
    monkeypatch.setattr(search_mod, "save_yield", lambda cache, kw_id, off_topic: saved.append(kw_id))

    async def _drain():
        async for _ in spider.start():
            pass

    with pytest.raises(SystemExit) as exit_exc:
        asyncio.run(_drain())

    assert exit_exc.value.code == pool.PROXY_EXHAUSTED_EXIT_CODE == 75
    assert saved == ["kw_1"]


def test_threads_comments_and_profiles_enable_hourly_cap_and_handle_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. comments.py sets enforce_hourly_cap = True and stops cleanly on RequestBudgetExceeded
    comment_spider = comments_mod.ThreadsCommentsSpider(post_id="123", dedupe="false")
    comment_spider._kafka = MagicMock()
    comment_spider._kafka.start = MagicMock(side_effect=lambda: asyncio.sleep(0))
    comment_spider._kafka.stop = MagicMock(side_effect=lambda: asyncio.sleep(0))

    fake_client = MagicMock()
    fake_client.enforce_hourly_cap = False
    fake_client.get_text_feed_replies.side_effect = RequestBudgetExceeded("cap")
    monkeypatch.setattr(comments_mod, "ThreadsGraphQLClient", lambda **kw: fake_client)

    async def _drain_comments():
        async for _ in comment_spider.start():
            pass

    asyncio.run(_drain_comments())
    assert fake_client.enforce_hourly_cap is True

    # 2. profiles.py sets enforce_hourly_cap = True and re-queues handle on RequestBudgetExceeded
    prof_cache = MagicMock()
    prof_cache.spop.side_effect = ["user_a", None]
    prof_client = MagicMock()
    prof_client.enforce_hourly_cap = False
    prof_client.fetch_profile.side_effect = RequestBudgetExceeded("cap")

    monkeypatch.setattr(profiles_mod, "RedisCache", lambda: prof_cache)
    monkeypatch.setattr(profiles_mod, "ThreadsGraphQLClient", lambda **kw: prof_client)

    rc = profiles_mod.run(max_profiles=5)
    assert rc == 0
    assert prof_client.enforce_hourly_cap is True
    prof_cache.sadd.assert_called_once_with(profiles_mod.PROFILE_QUEUE_REDIS_KEY, "user_a")


def test_threads_nested_limits_reads_settings_and_falls_back(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        comments_mod,
        "get_proxy_settings",
        lambda: {"threads_nested_feeds": 350, "threads_nested_pages": 12},
    )
    assert comments_mod._nested_limits() == (350, 12)

    def _unavailable():
        raise SettingsUnavailable("no db")

    monkeypatch.setattr(comments_mod, "get_proxy_settings", _unavailable)
    assert comments_mod._nested_limits() == (comments_mod.MAX_NESTED_FEEDS, comments_mod.MAX_NESTED_PAGES)


def test_threads_public_profile_doc_id_matches_constants() -> None:
    assert public_client.QUERIES[PROFILE_FRIENDLY_NAME]["doc_id"] == PROFILE_DOC_ID


def test_threads_client_has_no_dead_graphql_comments_methods() -> None:
    assert not hasattr(ThreadsGraphQLClient, "get_comments")
    assert not hasattr(ThreadsGraphQLClient, "COMMENTS_REDIS_KEY_TMPL")
    assert hasattr(FacebookGraphQLClient, "get_comments")
