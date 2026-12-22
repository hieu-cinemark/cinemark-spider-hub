"""Cookie Facebook xoay phải về DB để máy khác (Mac/VPS) dựng phiên từ bản mới, không phát lại cookie gốc đã cũ."""

from __future__ import annotations

import time

from social_crawler.accounts import cookie_db_sync

STORED = "c_user=61596549849541; xs=old:1; datr=D1; useragent=TW96aWxsYS81LjA="


def test_build_header_updates_values_keeps_user_agent_and_adds_new_cookies():
    header = cookie_db_sync.build_header(
        STORED, {"c_user": "61596549849541", "xs": "new:2", "datr": "D1", "wd": "1280x720"}
    )
    assert header == "c_user=61596549849541; xs=new:2; datr=D1; useragent=TW96aWxsYS81LjA=; wd=1280x720"


def test_build_header_drops_cookies_facebook_deleted():
    header = cookie_db_sync.build_header(STORED, {"c_user": "61596549849541", "xs": "x:3", "datr": "deleted"})
    assert "datr" not in header and "useragent=" in header


def test_build_header_refuses_dead_sessions():
    assert cookie_db_sync.build_header(STORED, {"c_user": "61596549849541", "xs": "deleted"}) is None
    assert cookie_db_sync.build_header(STORED, {"c_user": "deleted", "xs": "x:1"}) is None
    assert cookie_db_sync.build_header(STORED, {"xs": "x:1"}) is None


class _Cache:
    def __init__(self, imported_at=1.0):
        # Phiên Redis có mốc imported_at (như phiên đã qua ensure_session_current); None = phiên cũ không có mốc.
        self.data = {}
        if imported_at is not None:
            self.data["facebook:storage_state:acc@x.com"] = {"cookies": [], "imported_at": imported_at}

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value, ttl=None):
        self.data[key] = value


def _patch(monkeypatch, row_cookie=STORED, writes=None):
    writes = [] if writes is None else writes
    monkeypatch.setattr(cookie_db_sync.db_accounts, "get_account_pk", lambda platform, key: 7)
    monkeypatch.setattr(
        cookie_db_sync.db_accounts,
        "get_account_by_key",
        lambda platform, key: {"id": "61596549849541", "cookie": row_cookie},
    )
    monkeypatch.setattr(
        cookie_db_sync.db_accounts,
        "update_account_cookie",
        lambda platform, pk, cookie, owner_host=None: writes.append((pk, cookie)) or True,
    )
    return writes


def test_sync_writes_once_then_waits_for_the_interval(monkeypatch):
    writes = _patch(monkeypatch)
    cache = _Cache()
    first = {"c_user": "61596549849541", "xs": "new:2", "datr": "D1"}
    assert cookie_db_sync.sync(cache, "acc@x.com", first, now=1000.0) is True
    assert writes[0][0] == 7 and "xs=new:2" in writes[0][1] and "useragent=" in writes[0][1]
    # Cùng nội dung: không ghi lại. Nội dung đổi nhưng chưa tới hạn: chờ.
    assert cookie_db_sync.sync(cache, "acc@x.com", first, now=1001.0) is False
    assert cookie_db_sync.sync(cache, "acc@x.com", {**first, "xs": "new:3"}, now=1100.0) is False
    assert (
        cookie_db_sync.sync(
            cache, "acc@x.com", {**first, "xs": "new:3"}, now=1000.0 + cookie_db_sync.SYNC_INTERVAL_SECONDS + 1
        )
        is True
    )
    assert len(writes) == 2


def test_sync_ignores_another_identity_and_dead_sessions(monkeypatch):
    writes = _patch(monkeypatch)
    assert cookie_db_sync.sync(_Cache(), "acc@x.com", {"c_user": "999", "xs": "x:1"}) is False
    assert cookie_db_sync.sync(_Cache(), "acc@x.com", {"c_user": "61596549849541", "xs": "deleted"}) is False
    assert writes == []


def test_sync_never_raises(monkeypatch):
    def boom(*_args):
        raise RuntimeError("D1 down")

    monkeypatch.setattr(cookie_db_sync.db_accounts, "get_account_pk", boom)
    assert cookie_db_sync.sync(_Cache(), "acc@x.com", {"c_user": "61596549849541", "xs": "x:1"}) is False


def _patch_state(monkeypatch, writes):
    monkeypatch.setattr(cookie_db_sync.db_accounts, "get_account_pk", lambda platform, key: 7)
    monkeypatch.setattr(
        cookie_db_sync.db_accounts,
        "get_account_by_key",
        lambda platform, key: {"id": "61596549849541", "cookie": STORED},
    )

    def update(platform, pk, cookie, owner_host=None):
        writes.append((pk, cookie, owner_host))
        return True

    monkeypatch.setattr(cookie_db_sync.db_accounts, "update_account_cookie", update)
    monkeypatch.setattr(cookie_db_sync.session_owner, "current_host", lambda: "this-host")


def test_sync_passes_this_host_as_owner_guard(monkeypatch):
    writes = []
    _patch_state(monkeypatch, writes)
    first = {"c_user": "61596549849541", "xs": "new:2"}
    assert cookie_db_sync.sync(_Cache(), "acc@x.com", first, now=1000.0) is True
    assert writes[0][2] == "this-host"


def test_force_bypasses_the_throttle_but_not_unchanged_cookies(monkeypatch):
    writes = []
    _patch_state(monkeypatch, writes)
    cache = _Cache()
    first = {"c_user": "61596549849541", "xs": "new:2"}
    assert cookie_db_sync.sync(cache, "acc@x.com", first, now=1000.0) is True
    rotated = {**first, "xs": "new:3"}
    assert cookie_db_sync.sync(cache, "acc@x.com", rotated, now=1010.0) is False  # trong hạn chờ
    assert cookie_db_sync.sync(cache, "acc@x.com", rotated, now=1010.0, force=True) is True
    assert cookie_db_sync.sync(cache, "acc@x.com", rotated, now=1020.0, force=True) is False  # không đổi
    assert len(writes) == 2


def test_sync_final_reads_cookies_from_redis_state_and_forces(monkeypatch):
    writes = []
    _patch_state(monkeypatch, writes)
    cache = _Cache()
    cache.data["facebook:storage_state:acc@x.com"] = {
        "imported_at": 1.0,
        "cookies": [
            {"name": "c_user", "value": "61596549849541", "domain": ".facebook.com"},
            {"name": "xs", "value": "final:9", "domain": ".facebook.com"},
            {"name": "other", "value": "x", "domain": ".example.com"},
        ],
    }
    cache.data["facebook:cookie_db_sync:acc@x.com"] = {
        "digest": "old",
        "at": time.time(),
    }  # vừa ghi: bị chặn nếu không force
    assert cookie_db_sync.sync_final(cache, "acc@x.com") is True
    assert "xs=final:9" in writes[0][1] and "other" not in writes[0][1]


def test_sync_final_never_raises_without_state(monkeypatch):
    _patch_state(monkeypatch, [])
    assert cookie_db_sync.sync_final(_Cache(), "acc@x.com") is False


def _patch_row(monkeypatch, updated_at):
    monkeypatch.setattr(cookie_db_sync.db_accounts, "get_account_pk", lambda platform, key: 7)
    monkeypatch.setattr(
        cookie_db_sync.db_accounts,
        "get_account_by_key",
        lambda platform, key: {"id": "61596549849541", "cookie": STORED, "updated_at": updated_at},
    )
    writes = []
    monkeypatch.setattr(
        cookie_db_sync.db_accounts,
        "update_account_cookie",
        lambda platform, pk, cookie, owner_host=None: writes.append(cookie) or True,
    )
    return writes


def test_sync_never_overwrites_a_newer_db_cookie(monkeypatch):
    """Người vận hành vừa dán cookie mới vào DB (updated_at mới hơn mốc phiên): không được ghi phiên Redis cũ đè lên."""
    cookies = {"c_user": "61596549849541", "xs": "old-redis:1"}
    writes = _patch_row(monkeypatch, "2026-12-22T10:00:00Z")  # epoch lớn hơn imported_at=1.0
    assert cookie_db_sync.sync(_Cache(imported_at=1.0), "acc@x.com", cookies, force=True) is False
    assert writes == []
    # Phiên cũ không có mốc imported_at cũng không được ghi.
    assert cookie_db_sync.sync(_Cache(imported_at=None), "acc@x.com", cookies, force=True) is False
    # Phiên mới hơn DB thì ghi bình thường.
    assert cookie_db_sync.sync(_Cache(imported_at=4_000_000_000.0), "acc@x.com", cookies, force=True) is True
    assert len(writes) == 1


def test_sync_final_skips_d1_when_cookies_unchanged_since_last_write(monkeypatch):
    writes = []
    _patch_state(monkeypatch, writes)
    cache = _Cache()
    cache.data["facebook:storage_state:acc@x.com"]["cookies"] = [
        {"name": "c_user", "value": "61596549849541", "domain": ".facebook.com"},
        {"name": "xs", "value": "same:1", "domain": ".facebook.com"},
    ]
    assert cookie_db_sync.sync_final(cache, "acc@x.com") is True
    assert len(writes) == 1

    def boom(*_args):
        raise AssertionError("D1 must not be read")

    monkeypatch.setattr(cookie_db_sync.db_accounts, "get_account_pk", boom)
    assert cookie_db_sync.sync_final(cache, "acc@x.com") is False


def test_lease_drop_runs_final_sync_for_facebook_only(monkeypatch):
    from social_crawler.runtime import account_lease

    calls = []
    monkeypatch.setattr(cookie_db_sync, "sync_final", lambda cache, account: calls.append(account) or True)

    class Cache:
        def get(self, key):
            return {}

        def delete_if_equals(self, key, value):
            return True

    fb = account_lease._Held(cache=Cache(), key="k", value={}, platform="facebook", account="acc@x.com")
    threads = account_lease._Held(cache=Cache(), key="k", value={}, platform="threads", account="acc@x.com")
    lost = account_lease._Held(cache=Cache(), key="k", value={}, platform="facebook", account="lost@x.com", lost=True)
    account_lease._drop(fb)
    account_lease._drop(threads)
    account_lease._drop(lost)
    assert calls == ["acc@x.com"]


def test_lease_drop_skips_final_sync_when_lease_is_no_longer_ours(monkeypatch):
    from social_crawler.runtime import account_lease

    calls = []
    monkeypatch.setattr(cookie_db_sync, "sync_final", lambda cache, account: calls.append(account) or True)

    class Cache:
        def get(self, key):
            return {"token": "someone-else"}

        def delete_if_equals(self, key, value):
            return False

    held = account_lease._Held(
        cache=Cache(), key="k", value={"token": "mine"}, platform="facebook", account="acc@x.com"
    )
    account_lease._drop(held)
    assert calls == []
