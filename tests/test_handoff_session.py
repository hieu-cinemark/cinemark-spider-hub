"""Chuyển phiên Facebook giữa hai máy (scripts/handoff_session.py) và khoá sở hữu theo máy (runtime/session_owner.py)."""

from __future__ import annotations

import fnmatch
import json

import pytest

from scripts import handoff_session as handoff
from social_crawler.clients.redis import RedisCache
from social_crawler.db import accounts as db_accounts
from social_crawler.db.d1 import D1Error
from social_crawler.runtime import session_owner

ACCOUNT = "acc@x.com"
PREFIX = "social_crawler:"


class FakeRedisClient:
    """Redis giả trong bộ nhớ, đủ cho RedisCache: giá trị thô + hạn (mili giây còn lại)."""

    def __init__(self):
        self.data = {}
        self.ttl_ms = {}

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value, ex=None, px=None, nx=False):
        if nx and key in self.data:
            return None
        self.data[key] = value
        if px is not None:
            self.ttl_ms[key] = px
        elif ex is not None:
            self.ttl_ms[key] = ex * 1000
        else:
            self.ttl_ms.pop(key, None)
        return True

    def delete(self, key):
        self.data.pop(key, None)
        self.ttl_ms.pop(key, None)

    def pttl(self, key):
        if key not in self.data:
            return -2
        return self.ttl_ms.get(key, -1)

    def scan_iter(self, match=None, count=None):
        return [key for key in list(self.data) if fnmatch.fnmatch(key, match)]


def make_cache():
    cache = RedisCache.__new__(RedisCache)
    cache._prefix = PREFIX
    cache._client = FakeRedisClient()
    return cache


def put(cache, key, value, ttl_seconds=None):
    cache.set(key, value, ttl_seconds=ttl_seconds)


def state_json():
    return {
        "cookies": [
            {"name": "c_user", "value": "123", "domain": ".facebook.com"},
            {"name": "xs", "value": "fresh-xs", "domain": ".facebook.com"},
            {"name": "other", "value": "x", "domain": ".example.com"},
        ],
        "origins": [],
    }


def session_keys():
    return {
        f"facebook:storage_state:{ACCOUNT}": (state_json(), None),
        f"facebook:browser_identity:{ACCOUNT}": ({"user_agent": "UA"}, None),
        f"facebook:session_cache:{ACCOUNT}": ({"cookies": {"c_user": "123"}}, 604800),
        f"facebook:comments_query:{ACCOUNT}": ({"cookies": {"c_user": "123"}}, 5000),
    }


@pytest.fixture
def source():
    cache = make_cache()
    for key, (value, ttl) in session_keys().items():
        put(cache, key, value, ttl)
    put(cache, f"facebook:cookie_db_sync:{ACCOUNT}", {"digest": "d", "at": 1}, 100)
    return cache


@pytest.fixture
def target():
    cache = make_cache()
    put(cache, f"facebook:http_refresh_failed:{ACCOUNT}", 1, 1800)
    put(cache, f"facebook:protocol_pause:{ACCOUNT}", {"until": 1}, 300)
    return cache


@pytest.fixture
def database(monkeypatch):
    writes = []
    row = {"id": "123", "cookie": "c_user=123; xs=old-xs; useragent=abc"}
    monkeypatch.setattr(db_accounts, "get_account_pk", lambda platform, key: 7)
    monkeypatch.setattr(db_accounts, "get_account_by_key", lambda platform, key: row)

    def fake_update(platform, row_id, cookie):
        writes.append((row_id, cookie))
        return True

    monkeypatch.setattr(db_accounts, "update_account_cookie", fake_update)
    return writes


class FakeSessionHosts:
    """platform_accounts.session_host giả: một giá trị cho tài khoản thử, mô phỏng claim nguyên tử và D1 lỗi."""

    def __init__(self, owner=None):
        self.owner = owner
        self.available = True
        self.down = False
        self.reads = 0

    def get(self, platform, key):
        if self.down:
            raise D1Error("down")
        self.reads += 1
        return self.owner or None

    def claim(self, platform, key, host):
        if self.down:
            raise D1Error("down")
        if self.owner:
            return False
        self.owner = host
        return True

    def set(self, platform, key, host):
        if self.down:
            raise D1Error("down")
        self.owner = host
        return True


@pytest.fixture
def hosts(monkeypatch):
    fake = FakeSessionHosts()
    monkeypatch.setattr(db_accounts, "session_host_available", lambda: fake.available)
    monkeypatch.setattr(db_accounts, "get_session_host", fake.get)
    monkeypatch.setattr(db_accounts, "claim_session_host", fake.claim)
    monkeypatch.setattr(db_accounts, "set_session_host", fake.set)
    monkeypatch.setattr(session_owner, "current_host", lambda: "mac")
    return fake


def test_handoff_copies_with_ttl_clears_markers_and_deletes_source(source, target, database, hosts):
    code = handoff.run_handoff(ACCOUNT, "vps", source, target, dry_run=False)

    assert code == 0
    for key, (value, ttl) in session_keys().items():
        raw, ttl_ms = target.read_raw(key)
        assert json.loads(raw) == value
        if ttl is None:
            assert ttl_ms is None
        else:
            assert ttl_ms == ttl * 1000
        assert source.read_raw(key) == (None, None)
    assert target.get(f"facebook:http_refresh_failed:{ACCOUNT}") is None
    assert target.get(f"facebook:protocol_pause:{ACCOUNT}") is None
    assert source.get(f"facebook:cookie_db_sync:{ACCOUNT}") is None
    assert hosts.owner == "vps"
    assert len(database) == 1
    assert database[0][0] == 7
    assert "xs=fresh-xs" in database[0][1]
    assert "useragent=abc" in database[0][1]


def test_handoff_refuses_when_lane_lock_present(source, target, database, hosts):
    put(source, f"facebook:lane_lock:{ACCOUNT}", "host:0", 600)

    code = handoff.run_handoff(ACCOUNT, "vps", source, target, dry_run=False)

    assert code != 0
    assert target.read_raw(f"facebook:storage_state:{ACCOUNT}") == (None, None)
    assert source.read_raw(f"facebook:storage_state:{ACCOUNT}")[0] is not None
    assert database == []


def test_handoff_refuses_when_active_pointer_or_lane_pointer(source, target, database, hosts):
    put(source, "facebook:active_account", ACCOUNT)
    assert handoff.run_handoff(ACCOUNT, "vps", source, target, dry_run=False) != 0
    source.delete("facebook:active_account")
    put(source, "facebook:lane:host:0:account", ACCOUNT, 600)
    assert handoff.run_handoff(ACCOUNT, "vps", source, target, dry_run=False) != 0


def test_dry_run_writes_nothing(source, target, database, hosts, capsys):
    before_source = dict(source._client.data)
    before_target = dict(target._client.data)

    code = handoff.run_handoff(ACCOUNT, "vps", source, target, dry_run=True)

    assert code == 0
    assert source._client.data == before_source
    assert target._client.data == before_target
    assert database == []
    assert f"facebook:storage_state:{ACCOUNT}" in capsys.readouterr().out


def test_dry_run_does_not_set_owner(source, target, database, hosts):
    handoff.run_handoff(ACCOUNT, "vps", source, target, dry_run=True)

    assert hosts.owner is None


def test_handoff_keeps_source_when_owner_write_fails(source, target, database, hosts, monkeypatch):
    def failing(platform, key, host):
        raise D1Error("down")

    monkeypatch.setattr(db_accounts, "set_session_host", failing)

    code = handoff.run_handoff(ACCOUNT, "vps", source, target, dry_run=False)

    assert code == 3
    assert source.read_raw(f"facebook:storage_state:{ACCOUNT}")[0] is not None


def test_handoff_refuses_when_column_not_migrated(source, target, database, hosts):
    hosts.available = False

    code = handoff.run_handoff(ACCOUNT, "vps", source, target, dry_run=False)

    assert code == 2
    assert target.read_raw(f"facebook:storage_state:{ACCOUNT}") == (None, None)


def test_release_clears_owner_and_refuses_when_busy(source, hosts):
    hosts.owner = "vps"
    put(source, f"facebook:lane_lock:{ACCOUNT}", "host:0", 600)
    assert handoff.release_owner(ACCOUNT, source, dry_run=False) == 2
    assert hosts.owner == "vps"

    source.delete(f"facebook:lane_lock:{ACCOUNT}")
    assert handoff.release_owner(ACCOUNT, source, dry_run=True) == 0
    assert hosts.owner == "vps"
    assert handoff.release_owner(ACCOUNT, source, dry_run=False) == 0
    assert hosts.owner is None


def test_owner_check_skips_account_owned_by_other_host(hosts):
    cache = make_cache()
    hosts.owner = "vps"

    assert session_owner.claim_or_check(cache, ACCOUNT, "mac") is False
    assert session_owner.is_owned_by_other({"session_host": "vps"}, "mac") is True
    assert session_owner.is_owned_by_other({"session_host": "mac"}, "mac") is False
    assert session_owner.is_owned_by_other({"session_host": None}, "mac") is False
    # Không đổi chủ khi bị bỏ qua.
    assert hosts.owner == "vps"


def test_owner_check_claims_when_missing(hosts):
    cache = make_cache()

    assert session_owner.claim_or_check(cache, ACCOUNT, "mac") is True

    assert hosts.owner == "mac"
    # Máy khác đến sau thấy chủ đã có.
    other_cache = make_cache()
    assert session_owner.claim_or_check(other_cache, ACCOUNT, "vps") is False
    assert hosts.owner == "mac"


def test_owner_check_uses_cache_for_a_minute(hosts):
    cache = make_cache()
    hosts.owner = "mac"
    assert session_owner.claim_or_check(cache, ACCOUNT, "mac") is True
    reads = hosts.reads

    assert session_owner.claim_or_check(cache, ACCOUNT, "mac") is True
    assert hosts.reads == reads


def test_owner_check_when_d1_down(hosts, monkeypatch):
    cache = make_cache()
    hosts.owner = "mac"
    assert session_owner.claim_or_check(cache, ACCOUNT, "mac") is True
    hosts.down = True
    # Hết hạn "mới" nhưng vẫn nhớ chủ là máy này: cho qua.
    monkeypatch.setattr(session_owner, "OWNER_CACHE_FRESH_SECONDS", 0)
    assert session_owner.claim_or_check(cache, ACCOUNT, "mac") is True
    # Máy chưa từng xác nhận mình là chủ: bỏ qua tài khoản.
    assert session_owner.claim_or_check(make_cache(), ACCOUNT, "mac") is False


def test_owner_check_ignored_when_column_missing(hosts):
    hosts.available = False

    assert session_owner.claim_or_check(make_cache(), ACCOUNT, "mac") is True


def test_current_host_env_override(monkeypatch):
    monkeypatch.setenv("FACEBOOK_SESSION_HOST", "vps-main")
    assert session_owner.current_host() == "vps-main"


def test_ensure_facebook_session_skips_account_owned_by_other_host(monkeypatch, hosts):
    import asyncio

    from social_crawler.consumer import sessions
    from social_crawler.consumer.common import CrawlJobSkipped

    cache = make_cache()
    hosts.owner = "some-other-host"
    monkeypatch.setattr(sessions, "RedisCache", lambda: cache)

    with pytest.raises(CrawlJobSkipped):
        asyncio.run(sessions.ensure_facebook_session(ACCOUNT))


def test_missing_session_host_column_is_tolerated(monkeypatch):
    from social_crawler.db import accounts, d1

    queries = []

    def fake_query(sql, params=None):
        queries.append(sql)
        if "session_host" in sql:
            raise D1Error("HTTP 400: no such column: session_host")
        return [
            {
                "account_id": "1",
                "password": "",
                "totp_secret": "",
                "cookie": "",
                "token": "",
                "email": ACCOUNT,
                "email_password": "",
            }
        ]

    monkeypatch.setattr(d1, "query", fake_query)

    rows = accounts.get_accounts("facebook")

    assert len(rows) == 1
    assert rows[0]["session_host"] is None
    assert accounts.session_host_available() is False
    assert accounts.get_session_host("facebook", ACCOUNT) is None
    assert accounts.claim_session_host("facebook", ACCOUNT, "mac") is False
    monkeypatch.setattr(accounts, "_session_host_available", True)


def _fake_connection(host, port, db=0):
    from types import SimpleNamespace

    kwargs = {"host": host, "port": port, "db": db}
    return SimpleNamespace(
        _client=SimpleNamespace(connection_pool=SimpleNamespace(connection_kwargs=kwargs)), _prefix=PREFIX
    )


def test_same_redis_detection():
    assert handoff.same_redis(_fake_connection("127.0.0.1", 16379), _fake_connection("127.0.0.1", 16379)) is True
    assert handoff.same_redis(_fake_connection("127.0.0.1", 6379), _fake_connection("127.0.0.1", 16379)) is False
    assert handoff.same_redis(_fake_connection("127.0.0.1", 6379, 0), _fake_connection("127.0.0.1", 6379, 1)) is False


def test_handoff_refuses_when_source_and_target_are_the_same_redis(database, hosts, capsys):
    """Chế độ dùng chung Redis qua tunnel: không chép, không xoá phiên ở nguồn (sẽ xoá luôn phiên đích)."""
    same = _fake_connection("127.0.0.1", 16379)
    assert handoff.run_handoff(ACCOUNT, "vps", same, _fake_connection("127.0.0.1", 16379), dry_run=False) == 2
    assert "same Redis" in capsys.readouterr().out
    assert database == []
