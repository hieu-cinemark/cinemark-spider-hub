"""Phần dùng chung của phiên đăng nhập: đọc cookie, dựng storage_state, kiểm tra state, bắt request."""

import pytest

from social_crawler.spiders.common import session_state as ss


def test_parse_cookie_header_drops_junk_names_and_values_with_semicolon():
    parsed = ss.parse_cookie_header("c_user=1; xs=abc; bad name=x; also|bad=y; ok.name-1=2")
    assert parsed == {"c_user": "1", "xs": "abc", "ok.name-1": "2"}


def test_build_storage_state_uses_given_domain_and_http_only():
    state = ss.build_storage_state_from_cookies(
        "a=1; useragent=zzz; b=2",
        domain=".x.com",
        http_only={"a"},
        same_site="Lax",
        skip_names=frozenset({"useragent"}),
    )
    by_name = {c["name"]: c for c in state["cookies"]}
    assert set(by_name) == {"a", "b"}
    assert by_name["a"]["httpOnly"] is True and by_name["b"]["httpOnly"] is False
    assert by_name["a"]["domain"] == ".x.com" and by_name["a"]["sameSite"] == "Lax"


def test_build_storage_state_normalizes_extension_list():
    state = ss.build_storage_state_from_cookies(
        [{"name": "sessionid", "value": "v", "sameSite": "no_restriction", "expirationDate": 123}],
        domain=".x.com",
        http_only={"sessionid"},
        same_site="Lax",
    )
    cookie = state["cookies"][0]
    assert cookie["sameSite"] == "None" and cookie["expires"] == 123.0 and cookie["httpOnly"] is True


def test_is_valid_storage_state():
    good = {"cookies": [{"name": "c_user"}, {"name": "xs"}]}
    assert ss.is_valid_storage_state(good, ("c_user", "xs"))
    assert not ss.is_valid_storage_state(good, ("c_user", "datr"))
    assert not ss.is_valid_storage_state({"cookies": "x"}, ("c_user",))
    assert not ss.is_valid_storage_state(None, ("c_user",))


class _Page:
    def __init__(self):
        self.listeners = []

    def on(self, event, handler):
        self.listeners.append((event, handler))

    def remove_listener(self, event, handler):
        self.listeners.remove((event, handler))

    def wait_for_timeout(self, ms):
        return None


def test_capture_requests_removes_listener_even_when_trigger_fails():
    page = _Page()

    def trigger(_page):
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        ss.capture_requests(page, trigger, lambda request: True, timeout_s=0)
    assert page.listeners == []


def test_capture_requests_collects_matching_requests():
    page = _Page()

    def trigger(_page):
        handler = page.listeners[0][1]
        for url in ("a", "b", "a"):
            handler(url)

    captured = ss.capture_requests(page, trigger, lambda request: request == "a", timeout_s=0)
    assert captured == ["a", "a"] and page.listeners == []
