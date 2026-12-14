"""Cờ FACEBOOK_FULL_BODY: body/header GraphQL qua HTTP recipe giống request fetch của Chrome thật."""

import re
from typing import ClassVar
from unittest.mock import Mock

import pytest

from social_crawler.spiders.facebook.auth import sdk_fallback
from social_crawler.spiders.facebook.auth.graphql_client import FacebookGraphQLClient
from social_crawler.spiders.facebook.auth.http_refresh import extract_tokens

UA_MAC = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36"

FULL_STATIC = {
    "__a": "1",
    "__comet_req": "15",
    "fb_dtsg": "abc",
    "lsd": "lsd1",
    "__rev": "1040000001",
    "__hsi": "7000000000000000000",
    "__hs": "20801.HYP:comet_pkg.2.1...0",
    "__spin_t": "1760000000",
}


class FakeResponse:
    status_code = 200
    text = '{"data":{"ok":true}}'
    headers: ClassVar[dict] = {}


def make_client(monkeypatch, full_body, locale="vi_VN"):
    monkeypatch.setenv("FACEBOOK_FULL_BODY", "1" if full_body else "0")
    client = object.__new__(FacebookGraphQLClient)
    client._cache = {
        "recipe_source": sdk_fallback.SOURCE,
        "captured_at": 1.0,
        "doc_id": "1",
        "headers": {"user-agent": UA_MAC},
        "cookies": {"c_user": "123", "xs": "x", "locale": locale},
        "body_static": dict(FULL_STATIC),
    }
    client._profile = {"target": "chrome152_macos", "user_agent": UA_MAC}
    client._full_body = full_body
    client._full_body_req = 0
    client._full_body_session = sdk_fallback.new_session_token() if full_body else ""
    client._account = "a"
    client._redis = Mock()
    client._redis.get = lambda key: None
    client._ensure_lease = Mock()
    client._throttle = Mock()
    client._check_session_headers = Mock()
    client._session = Mock()
    client._session.post = Mock(return_value=FakeResponse())
    client._proxy_cfg = None
    return client


def run_once(client):
    try:
        client._run(doc_id="1", friendly_name="Q", template={}, template_source="test", overrides={})
    except Exception:  # noqa: BLE001, S110 - chỉ cần lấy request đã gửi
        pass
    kwargs = client._session.post.call_args.kwargs
    return kwargs["data"], kwargs["headers"]


def test_flag_off_body_exact_order(monkeypatch):
    client = make_client(monkeypatch, False)
    body, headers = run_once(client)
    for name in (
        "priority",
        "x-asbd-id",
        "sec-ch-ua-model",
        "sec-ch-ua-full-version-list",
        "sec-ch-ua-platform-version",
    ):
        assert name not in headers
    assert list(body) == [
        "__a",
        "__comet_req",
        "fb_dtsg",
        "lsd",
        "__rev",
        "__hsi",
        "fb_api_caller_class",
        "fb_api_req_friendly_name",
        "server_timestamps",
        "doc_id",
        "variables",
    ]


def test_flag_on_body_order_and_values(monkeypatch):
    client = make_client(monkeypatch, True)
    body, headers = run_once(client)
    assert list(body) == [
        "av",
        "__aaid",
        "__user",
        "__a",
        "__req",
        "__hs",
        "dpr",
        "__ccg",
        "__rev",
        "__s",
        "__hsi",
        "__comet_req",
        "fb_dtsg",
        "jazoest",
        "lsd",
        "__spin_r",
        "__spin_b",
        "__spin_t",
        "fb_api_caller_class",
        "fb_api_req_friendly_name",
        "server_timestamps",
        "variables",
        "doc_id",
    ]
    assert body["av"] == "123"
    assert body["__user"] == "123"
    assert body["__aaid"] == "0"
    assert body["__req"] == "1"
    assert body["jazoest"] == "2294"
    assert body["dpr"] == "2"
    assert body["__ccg"] == "EXCELLENT"
    assert body["__spin_r"] == body["__rev"]
    assert body["__spin_b"] == "trunk"
    assert "__crn" not in body
    assert "__dyn" not in body
    assert headers["priority"] == "u=1, i"
    assert headers["x-asbd-id"] == "359341"
    assert headers["sec-ch-ua-model"] == '""'
    assert headers["sec-ch-ua-platform-version"] == '"26.6.2"'
    assert headers["sec-ch-ua-full-version-list"] == '"Not?A_Brand";v="24.0.0.0", "Chromium";v="152.0.7977.82"'
    assert headers["accept-language"] == "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7"
    assert "x-fb-navigation-chain" not in headers
    assert "cache-control" not in headers or headers["cache-control"] is None


def test_flag_on_req_counter_and_session_token_stable(monkeypatch):
    client = make_client(monkeypatch, True)
    seen = []
    for _ in range(3):
        body, _headers = run_once(client)
        seen.append(body)
    assert [b["__req"] for b in seen] == ["1", "2", "3"]
    assert len({b["__s"] for b in seen}) == 1
    assert re.fullmatch(r"[a-z0-9]{6}:[a-z0-9]{6}:[a-z0-9]{6}", seen[0]["__s"])


def test_flag_on_jazoest_follows_current_dtsg(monkeypatch):
    client = make_client(monkeypatch, True)
    client._cache["body_static"]["fb_dtsg"] = "abd"
    body, _headers = run_once(client)
    assert body["jazoest"] == "2" + str(97 + 98 + 100)


def test_flag_on_locale_default_english(monkeypatch):
    client = make_client(monkeypatch, True, locale="en_US")
    _body, headers = run_once(client)
    assert headers["accept-language"] == "en-US,en;q=0.9"


def test_flag_on_keeps_crn_only_when_recipe_has_it(monkeypatch):
    client = make_client(monkeypatch, True)
    client._cache["body_static"]["__crn"] = "comet.fbweb.CometHomeRoute"
    body, _headers = run_once(client)
    assert body["__crn"] == "comet.fbweb.CometHomeRoute"


def test_flag_off_strips_full_body_only_fields_from_http_recipe(monkeypatch):
    client = make_client(monkeypatch, False)
    client._cache["body_static"].update(
        {"__spin_r": "1", "__spin_b": "trunk", "dpr": "2", "__ccg": "GOOD", "__hs": "h"}
    )
    body, _headers = run_once(client)
    for key in ("__spin_r", "__spin_b", "dpr", "__ccg", "__hs"):
        assert key not in body


def test_helpers():
    assert sdk_fallback.compute_jazoest("abc") == "2294"
    assert sdk_fallback.to_base36(1) == "1"
    assert sdk_fallback.to_base36(36) == "10"
    assert sdk_fallback.to_base36(35) == "z"


def test_extract_tokens_site_data():
    html = (
        '{"haste_session":"20801.HYP:comet_pkg.2.1...0","__spin_r":1040000001,"__spin_b":"trunk","__spin_t":1760000000,'
        '"hsi":"7000000000000000000","server_revision":1040000001,"pr":2,"connectionClass":"EXCELLENT"}'
        '"DTSGInitialData",[],{"token":"abc"} "LSD",[],{"token":"lsd1"}'
    )
    tokens = extract_tokens(html)
    assert tokens["__hs"] == "20801.HYP:comet_pkg.2.1...0"
    assert tokens["__spin_r"] == "1040000001"
    assert tokens["__spin_b"] == "trunk"
    assert tokens["__spin_t"] == "1760000000"
    assert tokens["dpr"] == "2"
    assert tokens["__ccg"] == "EXCELLENT"
    assert tokens["__rev"] == "1040000001"
    assert tokens["fb_dtsg"] == "abc"
    assert tokens["lsd"] == "lsd1"


def test_extract_tokens_omits_missing_fields():
    tokens = extract_tokens('"DTSGInitialData",[],{"token":"abc"}')
    assert tokens == {"fb_dtsg": "abc"}


def test_flag_default_off(monkeypatch):
    monkeypatch.delenv("FACEBOOK_FULL_BODY", raising=False)
    assert sdk_fallback.full_body_enabled() is False
    monkeypatch.setenv("FACEBOOK_FULL_BODY", "1")
    assert sdk_fallback.full_body_enabled() is True


@pytest.mark.parametrize("value", ["0", "off", ""])
def test_flag_off_values(monkeypatch, value):
    monkeypatch.setenv("FACEBOOK_FULL_BODY", value)
    assert sdk_fallback.full_body_enabled() is False
