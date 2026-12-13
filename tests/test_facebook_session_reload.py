"""Phiên Facebook trong Redis cũ hơn cookie người vận hành vừa lưu vào DB phải được dựng lại từ DB, không phát lại phiên cũ."""

from __future__ import annotations

import base64
import copy

import pytest

from social_crawler.constants import facebook as fb
from social_crawler.db import account_events
from social_crawler.db import accounts as db_accounts
from social_crawler.spiders.common import comet_graphql_client as cgc
from social_crawler.spiders.facebook.auth import cookies as fb_cookies
from social_crawler.spiders.facebook.auth.cookies import IMPORTED_AT_KEY, ensure_session_current, merge_http_state
from social_crawler.spiders.facebook.auth.identity import IDENTITY_KEY

ACCOUNT = "acc@x.com"
OLD_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/151.0.0.0 Safari/537.36"
NEW_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/152.0.0.0 Safari/537.36"
STATE_KEY = fb.STATE_REDIS_KEY_TMPL.format(account=ACCOUNT)
RECIPE_KEYS = [
    fb.CACHE_REDIS_KEY_TMPL.format(account=ACCOUNT),
    fb.COMMENTS_REDIS_KEY_TMPL.format(account=ACCOUNT),
    fb.REPLIES_REDIS_KEY_TMPL.format(account=ACCOUNT),
]
IDENTITY = IDENTITY_KEY.format(account=ACCOUNT)

# 2026-12-10T00:00:00+00:00
DB_EPOCH = 1796860800.0
DB_UPDATED_AT = "2026-12-10T00:00:00.000000+00:00"


class FakeCache:
    def __init__(self):
        self.data = {}

    def get(self, key):
        return copy.deepcopy(self.data.get(key))

    def set(self, key, value, **kwargs):
        self.data[key] = copy.deepcopy(value)

    def delete(self, key):
        self.data.pop(key, None)


def state_with(xs_value, imported_at=None):
    state = {
        "cookies": [
            {"name": "c_user", "value": "123", "domain": ".facebook.com", "expires": -1},
            {"name": "xs", "value": xs_value, "domain": ".facebook.com", "expires": -1},
        ],
        "origins": [],
    }
    if imported_at is not None:
        state[IMPORTED_AT_KEY] = imported_at
    return state


def db_cookie_header():
    encoded_ua = base64.b64encode(NEW_UA.encode()).decode()
    return f"c_user=123; xs=new-xs; datr=device; useragent={encoded_ua}"


def cache_with_session(imported_at):
    cache = FakeCache()
    cache.set(STATE_KEY, state_with("old-xs", imported_at))
    cache.set(IDENTITY, {"user_agent": OLD_UA})
    for key in RECIPE_KEYS:
        cache.set(key, {"cookies": {"c_user": "123", "xs": "old-xs"}})
    return cache


@pytest.fixture
def database(monkeypatch):
    row = {"id": "123", "cookie": db_cookie_header(), "updated_at": DB_UPDATED_AT}
    holder = {"row": row}
    monkeypatch.setattr(db_accounts, "get_account_by_key", lambda platform, key: holder["row"])
    events = []
    monkeypatch.setattr(account_events, "record", lambda *args, **kwargs: events.append((args, kwargs)))
    holder["events"] = events
    return holder


def xs_of(state):
    for cookie in state["cookies"]:
        if cookie["name"] == "xs":
            return cookie["value"]
    return None


def test_db_cookie_newer_rebuilds_state_and_clears_recipes(database):
    cache = cache_with_session(imported_at=DB_EPOCH - 3600)

    result = ensure_session_current(cache, ACCOUNT)

    assert result == fb_cookies.SESSION_RELOADED
    state = cache.get(STATE_KEY)
    assert xs_of(state) == "new-xs"
    assert state[IMPORTED_AT_KEY] == DB_EPOCH
    assert cache.get(IDENTITY)["user_agent"] == NEW_UA
    for key in RECIPE_KEYS:
        assert cache.get(key) is None
    assert database["events"][0][0][2] == "session_reloaded_from_db"
    assert database["events"][0][1]["reason"] == "db_cookie_newer"


def test_state_newer_than_db_is_kept(database):
    cache = cache_with_session(imported_at=DB_EPOCH + 3600)

    result = ensure_session_current(cache, ACCOUNT)

    assert result == fb_cookies.SESSION_CURRENT
    assert xs_of(cache.get(STATE_KEY)) == "old-xs"
    assert cache.get(IDENTITY)["user_agent"] == OLD_UA
    for key in RECIPE_KEYS:
        assert cache.get(key) is not None
    assert database["events"] == []


def test_legacy_state_without_timestamp_is_rebuilt_from_db(database):
    cache = cache_with_session(imported_at=None)

    result = ensure_session_current(cache, ACCOUNT)

    assert result == fb_cookies.SESSION_RELOADED
    state = cache.get(STATE_KEY)
    assert xs_of(state) == "new-xs"
    assert state[IMPORTED_AT_KEY] == DB_EPOCH
    for key in RECIPE_KEYS:
        assert cache.get(key) is None
    assert database["events"][0][1]["reason"] == "state_without_timestamp"


def test_legacy_state_is_kept_when_db_has_no_cookie(database):
    database["row"] = {"id": "123", "cookie": "", "updated_at": DB_UPDATED_AT}
    cache = cache_with_session(imported_at=None)

    assert ensure_session_current(cache, ACCOUNT) == fb_cookies.SESSION_CURRENT
    assert xs_of(cache.get(STATE_KEY)) == "old-xs"


def test_database_lookup_failure_fails_closed(database):
    database["row"] = None
    cache = cache_with_session(imported_at=DB_EPOCH + 3600)

    assert ensure_session_current(cache, ACCOUNT) == fb_cookies.SESSION_UNVERIFIED
    assert xs_of(cache.get(STATE_KEY)) == "old-xs"


def test_row_without_updated_at_is_stamped_once_then_kept(database):
    database["row"] = {"id": "123", "cookie": db_cookie_header(), "updated_at": None}
    cache = cache_with_session(imported_at=None)

    assert ensure_session_current(cache, ACCOUNT) == fb_cookies.SESSION_RELOADED
    assert cache.get(STATE_KEY)[IMPORTED_AT_KEY] > 0
    assert ensure_session_current(cache, ACCOUNT) == fb_cookies.SESSION_CURRENT


def test_no_session_in_redis_is_left_for_seed(database):
    cache = FakeCache()

    assert ensure_session_current(cache, ACCOUNT) == fb_cookies.SESSION_CURRENT
    assert cache.data == {}


def test_cookie_rotation_keeps_imported_at():
    state = state_with("old-xs", imported_at=DB_EPOCH)

    merged = merge_http_state(state, {"c_user": "123", "xs": "rotated-xs"})

    assert xs_of(merged) == "rotated-xs"
    assert merged[IMPORTED_AT_KEY] == DB_EPOCH


def test_save_browser_state_keeps_imported_at_of_previous_state():
    cache = FakeCache()
    cache.set(STATE_KEY, state_with("old-xs", imported_at=DB_EPOCH))

    fb_cookies.save_browser_state(cache, ACCOUNT, state_with("browser-xs"))

    saved = cache.get(STATE_KEY)
    assert xs_of(saved) == "browser-xs"
    assert saved[IMPORTED_AT_KEY] == DB_EPOCH


def test_seed_from_db_stores_state_with_timestamp(database, monkeypatch):
    from social_crawler.spiders.facebook.auth import sdk_fallback

    monkeypatch.setattr(db_accounts, "is_account_usable", lambda *args: True)
    monkeypatch.setattr(db_accounts, "session_setup_blocked", lambda *args: False)
    monkeypatch.setattr(sdk_fallback, "enabled", lambda: True)
    cache = FakeCache()

    recipe = sdk_fallback.seed(cache, ACCOUNT)

    assert recipe["cookies"]["xs"] == "new-xs"
    assert cache.get(STATE_KEY)[IMPORTED_AT_KEY] == DB_EPOCH


def test_seed_replaces_stale_state_with_db_cookie(database, monkeypatch):
    from social_crawler.spiders.facebook.auth import sdk_fallback

    monkeypatch.setattr(db_accounts, "is_account_usable", lambda *args: True)
    monkeypatch.setattr(db_accounts, "session_setup_blocked", lambda *args: False)
    monkeypatch.setattr(sdk_fallback, "enabled", lambda: True)
    cache = cache_with_session(imported_at=DB_EPOCH - 3600)

    recipe = sdk_fallback.seed(cache, ACCOUNT)

    assert recipe["cookies"]["xs"] == "new-xs"
    assert recipe["headers"]["user-agent"] == NEW_UA


def test_seed_from_db_also_saves_user_agent_identity(database, monkeypatch):
    from social_crawler.spiders.facebook.auth import sdk_fallback

    monkeypatch.setattr(db_accounts, "is_account_usable", lambda *args: True)
    monkeypatch.setattr(db_accounts, "session_setup_blocked", lambda *args: False)
    monkeypatch.setattr(sdk_fallback, "enabled", lambda: True)
    cache = FakeCache()

    sdk_fallback.seed(cache, ACCOUNT)

    # Bước dựng recipe sau đó có thể hỏng; lần seed sau vẫn phải có UA (13/12/2026: cookie_refused missing_user_agent trên VPS).
    assert cache.get(IDENTITY)["user_agent"] == NEW_UA


def test_seed_recovers_user_agent_for_state_built_from_db(database, monkeypatch):
    from social_crawler.spiders.facebook.auth import sdk_fallback

    monkeypatch.setattr(db_accounts, "is_account_usable", lambda *args: True)
    monkeypatch.setattr(db_accounts, "session_setup_blocked", lambda *args: False)
    monkeypatch.setattr(sdk_fallback, "enabled", lambda: True)
    cache = FakeCache()
    built = fb_cookies.build_storage_state_from_cookies(fb_cookies.parse_cookie_header(db_cookie_header()))
    cache.set(STATE_KEY, {**built, IMPORTED_AT_KEY: DB_EPOCH})

    recipe = sdk_fallback.seed(cache, ACCOUNT)

    assert recipe["headers"]["user-agent"] == NEW_UA
    assert cache.get(IDENTITY)["user_agent"] == NEW_UA


def test_seed_never_borrows_db_user_agent_for_imported_state(database, monkeypatch):
    from social_crawler.spiders.facebook.auth import sdk_fallback

    monkeypatch.setattr(db_accounts, "is_account_usable", lambda *args: True)
    monkeypatch.setattr(db_accounts, "session_setup_blocked", lambda *args: False)
    monkeypatch.setattr(sdk_fallback, "enabled", lambda: True)
    cache = FakeCache()
    # Nhập tay sau lần lưu DB: mốc khác updated_at, không được gắn UA của cookie DB.
    built = fb_cookies.build_storage_state_from_cookies(fb_cookies.parse_cookie_header(db_cookie_header()))
    cache.set(STATE_KEY, {**built, IMPORTED_AT_KEY: DB_EPOCH + 600})

    assert sdk_fallback.seed(cache, ACCOUNT) is None
    assert cache.get(IDENTITY) is None


def test_import_cookies_stamps_state(monkeypatch):
    from social_crawler.runtime import account_lease

    cache = FakeCache()
    monkeypatch.setattr(fb_cookies, "RedisCache", lambda: cache)
    monkeypatch.setattr(account_events, "record", lambda *args, **kwargs: None)

    class NoLease:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    monkeypatch.setattr(account_lease, "hold", lambda *args, **kwargs: NoLease())
    fb_cookies.import_cookies(db_cookie_header(), ACCOUNT)

    assert cache.get(STATE_KEY)[IMPORTED_AT_KEY] > 0


class FakeRedis:
    def __init__(self, data):
        self.data = dict(data)

    def get(self, key):
        return self.data.get(key)

    def delete(self, key):
        self.data.pop(key, None)


def make_client(platform, data):
    client = object.__new__(cgc.CometGraphQLClient)
    client.PLATFORM = platform
    client.CACHE_REDIS_KEY_TMPL = f"{platform}:session_cache:{{account}}"
    client.ACTIVE_ACCOUNT_REDIS_KEY = f"{platform}:active_account"
    client._account = ACCOUNT
    client._redis = FakeRedis(data)
    return client


def patch_rest(monkeypatch):
    monkeypatch.setattr(db_accounts, "rest_account_until", lambda *args: True)
    monkeypatch.setattr(db_accounts, "get_account_by_key", lambda *args: {"id": "123"})
    monkeypatch.setattr(db_accounts, "record_cookie_check", lambda *args, **kwargs: None)


def test_drop_rejected_session_clears_state_and_recipes_for_facebook(monkeypatch):
    patch_rest(monkeypatch)
    data = {key: {"x": 1} for key in RECIPE_KEYS}
    data[STATE_KEY] = state_with("old-xs", DB_EPOCH)
    data[IDENTITY] = {"user_agent": OLD_UA}
    data["facebook:active_account"] = ACCOUNT
    client = make_client("facebook", data)

    client._drop_rejected_session("HTTP 401")

    # Danh tính trình duyệt được giữ cố ý (xem comment trong _drop_rejected_session).
    assert client._redis.data == {IDENTITY: {"user_agent": OLD_UA}}


def test_drop_rejected_session_leaves_threads_state_alone(monkeypatch):
    patch_rest(monkeypatch)
    threads_state = "threads:storage_state:" + ACCOUNT
    data = {f"threads:session_cache:{ACCOUNT}": {"x": 1}, threads_state: {"cookies": []}}
    client = make_client("threads", data)

    client._drop_rejected_session("HTTP 401")

    assert client._redis.data == {threads_state: {"cookies": []}}


def test_browser_storage_state_keeps_only_playwright_keys():
    state = {**state_with("xs-value", imported_at=DB_EPOCH), "extra": 1}

    cleaned = fb_cookies.browser_storage_state(state)

    assert set(cleaned) == {"cookies", "origins"}
    assert cleaned["cookies"] == state["cookies"]
    # Là bản sao: sửa bản sạch không đổi state gốc.
    cleaned["cookies"].append({"name": "x"})
    assert len(state["cookies"]) == 2
    assert state[IMPORTED_AT_KEY] == DB_EPOCH


def test_carry_imported_at_uses_previous_only_when_missing():
    previous = state_with("a", imported_at=DB_EPOCH)

    assert fb_cookies.carry_imported_at(previous, state_with("b"))[IMPORTED_AT_KEY] == DB_EPOCH
    assert fb_cookies.carry_imported_at(previous, state_with("b", imported_at=5.0))[IMPORTED_AT_KEY] == 5.0
    assert IMPORTED_AT_KEY not in fb_cookies.carry_imported_at(None, state_with("b"))
