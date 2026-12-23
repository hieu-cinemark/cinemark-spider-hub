"""Pool tài khoản + proxy ở tầng runtime: tài khoản không pool bị từ chối, proxy chỉ lấy trong pool, pool rỗng thì xếp lại."""

import pytest

from social_crawler.runtime import pool, proxy_lease


def _proxy_row(row_id: int) -> dict:
    return {
        "id": row_id,
        "platform": "facebook",
        "proxy_url": f"10.0.0.{row_id}:80",
        "username": "u",
        "password": "p",
        "login_use_proxy": True,
        "ip_type": "rotating",
        "provider_key": None,
        "provider_ref": None,
    }


class _Cache:
    def __init__(self):
        self.d = {}

    def get(self, key):
        return self.d.get(key)

    def set_nx(self, key, value, ttl):
        if key in self.d:
            return False
        self.d[key] = value
        return True

    def expire(self, key, ttl):
        pass


def test_account_without_pool_raises_and_never_touches_proxies(monkeypatch):
    monkeypatch.setattr(pool, "get_account_pool_id", lambda platform, key: None)

    def must_not_run(*args, **kwargs):
        raise AssertionError("proxy must not be claimed for an account without a pool")

    monkeypatch.setattr(proxy_lease, "_candidates", must_not_run)
    monkeypatch.setattr(pool, "claim_proxy", must_not_run)

    with pytest.raises(pool.AccountHasNoPoolError):
        pool.acquire_proxy_for_account("facebook", "orphan@x.com", required=True)


def test_no_pool_error_is_not_requeued(monkeypatch):
    # Không phải ProxyPoolExhaustedError: abort_spider thoát 1 (thất bại), không phải 75 (xếp lại).
    assert not issubclass(pool.AccountHasNoPoolError, pool.ProxyPoolExhaustedError)
    with pytest.raises(SystemExit) as exit_info:
        pool.abort_spider_for_network_error(pool.AccountHasNoPoolError("no pool"))
    assert exit_info.value.code == 1


def test_claim_uses_only_the_pool_candidates(monkeypatch):
    seen = []

    def candidates(platform, pool_id):
        seen.append((platform, pool_id))
        return [_proxy_row(1)]

    monkeypatch.setattr(pool, "get_account_pool_id", lambda platform, key: "pool_x")
    monkeypatch.setattr(proxy_lease, "_candidates", candidates)
    monkeypatch.setattr(proxy_lease, "_mark_used", lambda proxy_id: None)
    monkeypatch.setattr(proxy_lease, "RedisCache", _Cache)

    proxy = pool.acquire_proxy_for_account("facebook", "acc1", required=True)

    assert proxy["id"] == 1
    assert seen == [("facebook", "pool_x")]


def test_empty_pool_is_requeued_not_borrowed(monkeypatch):
    monkeypatch.setattr(pool, "get_account_pool_id", lambda platform, key: "pool_empty")
    monkeypatch.setattr(proxy_lease, "_candidates", lambda platform, pool_id: [])
    monkeypatch.setattr(proxy_lease, "RedisCache", _Cache)

    def must_not_borrow(*args, **kwargs):
        raise AssertionError("must not fall back to another proxy source")

    monkeypatch.setattr(pool, "claim_proxy", must_not_borrow)

    with pytest.raises(pool.ProxyPoolExhaustedError):
        pool.acquire_proxy_for_account("facebook", "acc1", required=True)
    with pytest.raises(SystemExit) as exit_info:
        try:
            pool.acquire_proxy_for_account("facebook", "acc1", required=True)
        except pool.ProxyPoolExhaustedError as exc:
            pool.abort_spider_for_network_error(exc)
    assert exit_info.value.code == pool.PROXY_EXHAUSTED_EXIT_CODE


def test_busy_pool_is_requeued(monkeypatch):
    rows = [_proxy_row(1)]
    monkeypatch.setattr(pool, "get_account_pool_id", lambda platform, key: "pool_x")
    monkeypatch.setattr(proxy_lease, "_candidates", lambda platform, pool_id: rows)
    monkeypatch.setattr(proxy_lease, "_mark_used", lambda proxy_id: None)
    cache = _Cache()
    monkeypatch.setattr(proxy_lease, "RedisCache", lambda: cache)

    assert pool.acquire_proxy_for_account("facebook", "acc1", required=True)["id"] == 1
    with pytest.raises(pool.ProxyPoolExhaustedError):
        pool.acquire_proxy_for_account("facebook", "acc2", required=True)


def test_pool_lookup_failure_requeues_instead_of_calling_it_no_pool(monkeypatch):
    from social_crawler.db import d1

    def broken(platform, key):
        raise d1.D1Error("boom")

    monkeypatch.setattr(pool, "get_account_pool_id", broken)

    with pytest.raises(pool.ProxyPoolExhaustedError):
        pool.acquire_proxy_for_account("facebook", "acc1", required=True)


def test_guest_slot_without_account_keeps_using_claim_proxy(monkeypatch):
    monkeypatch.setattr(pool, "claim_proxy", lambda platform: {"id": 7, "url": "1.1.1.1:1", "platform": platform})

    assert pool.acquire_proxy_for_account("facebook", None)["id"] == 7


# Khe "default": không có tài khoản có pool thì bootstrap không được chạy bằng slot "default" (không pool, không giữ chỗ proxy).


def _forbid_browser(monkeypatch, module):
    def must_not_run(*args, **kwargs):
        raise AssertionError("must not touch the default slot / launch a browser / take a proxy")

    monkeypatch.setattr(module, "launch_chromium", must_not_run)
    monkeypatch.setattr(module.account_lease, "acquire", must_not_run)
    monkeypatch.setattr(pool, "acquire_proxy", must_not_run)
    monkeypatch.setattr(pool, "claim_proxy", must_not_run)
    monkeypatch.setattr(module.pool, "acquire_proxy_for_account", must_not_run)


def _run_bootstrap_context(module, platform):
    return module._get_authenticated_context(None, _Cache(), True)


@pytest.mark.parametrize("platform", ["threads", "facebook"])
def test_bootstrap_without_account_requeues_when_pooled_accounts_are_resting(monkeypatch, platform):
    if platform == "threads":
        from social_crawler.spiders.threads.auth import bootstrap as module
    else:
        from social_crawler.spiders.facebook.auth import bootstrap_context as module
    monkeypatch.setattr(module, "next_account", lambda *args: None)
    monkeypatch.setattr(pool, "has_enabled_accounts", lambda plat: True)
    monkeypatch.setattr(pool, "count_enabled_accounts_without_pool", lambda plat: 0)
    _forbid_browser(monkeypatch, module)

    with pytest.raises(pool.ProxyPoolExhaustedError):
        _run_bootstrap_context(module, platform)


@pytest.mark.parametrize("platform", ["threads", "facebook"])
def test_bootstrap_with_only_unpooled_accounts_is_not_requeued(monkeypatch, platform):
    if platform == "threads":
        from social_crawler.spiders.threads.auth import bootstrap as module
    else:
        from social_crawler.spiders.facebook.auth import bootstrap_context as module
    monkeypatch.setattr(module, "next_account", lambda *args: None)
    monkeypatch.setattr(pool, "has_enabled_accounts", lambda plat: False)
    monkeypatch.setattr(pool, "count_enabled_accounts_without_pool", lambda plat: 2)
    _forbid_browser(monkeypatch, module)

    with pytest.raises(pool.AccountHasNoPoolError):
        _run_bootstrap_context(module, platform)


@pytest.mark.parametrize("platform", ["threads", "facebook"])
def test_bootstrap_with_no_account_at_all_raises_plain_error(monkeypatch, platform):
    if platform == "threads":
        from social_crawler.spiders.threads.auth import bootstrap as module
    else:
        from social_crawler.spiders.facebook.auth import bootstrap_context as module
    monkeypatch.setattr(module, "next_account", lambda *args: None)
    monkeypatch.setattr(pool, "has_enabled_accounts", lambda plat: False)
    monkeypatch.setattr(pool, "count_enabled_accounts_without_pool", lambda plat: 0)
    _forbid_browser(monkeypatch, module)

    with pytest.raises(RuntimeError) as error_info:
        _run_bootstrap_context(module, platform)
    assert not isinstance(error_info.value, (pool.ProxyPoolExhaustedError, pool.AccountHasNoPoolError))


def test_default_slot_is_only_usable_for_manual_login(monkeypatch):
    from social_crawler.db import accounts, d1

    monkeypatch.setattr(d1, "query", lambda sql, params=None: [])

    assert accounts.is_account_usable("facebook", "default") is False
    assert accounts.is_account_usable("facebook", "default", allow_default=True) is True
    assert accounts.is_account_usable("facebook", "da-xoa", allow_default=True) is False


def test_is_account_usable_fails_closed_on_d1_error(monkeypatch):
    from social_crawler.db import accounts, d1

    def broken(sql, params=None):
        raise d1.D1Error("no such column: pool_id")

    monkeypatch.setattr(d1, "query", broken)

    assert accounts.is_account_usable("facebook", "acc") is False
    assert accounts.is_account_usable("facebook", "default", allow_default=True) is False


def test_required_proxy_with_account_raises_even_when_platform_has_no_proxy_rows(monkeypatch):
    monkeypatch.setattr(pool, "get_account_pool_id", lambda platform, key: "pool_x")
    monkeypatch.setattr(proxy_lease, "_candidates", lambda platform, pool_id: [])
    monkeypatch.setattr(proxy_lease, "RedisCache", _Cache)
    monkeypatch.setattr(pool, "platform_has_any_proxy", lambda platform: False)

    with pytest.raises(pool.ProxyPoolExhaustedError):
        pool.acquire_proxy_for_account("tiktok", "acc1", required=True)
    # Không bắt buộc proxy thì vẫn trả None như trước.
    assert pool.acquire_proxy_for_account("tiktok", "acc1", required=False) is None


def test_all_enabled_accounts_without_pool_alerts_telegram(monkeypatch):
    from social_crawler.accounts import warmup

    events = []

    class FakeLogger:
        def error(self, event, **kwargs):
            events.append(("error", event, kwargs))

        def warning(self, event, **kwargs):
            events.append(("warning", event, kwargs))

        def debug(self, event, **kwargs):
            pass

    monkeypatch.setattr(warmup, "unwarmed_account_ids", lambda platform: set())
    monkeypatch.setattr(pool, "claim_account", lambda platform, exclude: None)
    monkeypatch.setattr(pool, "count_enabled_accounts_without_pool", lambda platform: 3)
    monkeypatch.setattr(pool, "has_enabled_accounts", lambda platform: False)
    monkeypatch.setattr(pool, "logger", FakeLogger())

    assert pool.acquire_account("facebook") is None

    assert (
        "error",
        "all_enabled_accounts_without_pool",
        {"telegram": True, "platform": "facebook", "count": 3},
    ) in events


def test_tiktok_refresh_identity_skips_account_without_pool(monkeypatch):
    from social_crawler.spiders.tiktok.auth import bootstrap as module

    monkeypatch.setattr(module, "get_account_by_row_id", lambda platform, row_id: {"id": "dev1", "cookie": "ttwid=1"})
    monkeypatch.setattr(pool, "get_account_pool_id", lambda platform, key: None)

    def must_not_run(*args, **kwargs):
        raise AssertionError("an account without a pool must not open a browser or take a proxy")

    monkeypatch.setattr(module, "sync_playwright", must_not_run)
    monkeypatch.setattr(module, "launch_chromium", must_not_run)
    monkeypatch.setattr(module, "update_tiktok_identity", must_not_run)
    monkeypatch.setattr(pool, "acquire_proxy_for_account", must_not_run)

    assert module.refresh_identity(5) is None


def test_nurture_skips_account_without_pool_and_continues(monkeypatch):
    from social_crawler.accounts import nurture

    monkeypatch.setattr(nurture, "load_state", lambda platform, account, cache, key: {"cookies": []})
    monkeypatch.setattr(nurture, "extract_user_agent", lambda cookies, upgrade=False: None)

    def no_pool(platform, account_key):
        raise pool.AccountHasNoPoolError("no pool")

    monkeypatch.setattr(nurture, "proxy_for", no_pool)

    def must_not_launch(*args, **kwargs):
        raise AssertionError("must not launch a browser for an account without a pool")

    monkeypatch.setattr(nurture, "launch_chromium", must_not_launch)

    result = nurture.nurture_one(
        None,
        platform="threads",
        account={"id": "t1", "cookie": ""},
        redis_cache=_Cache(),
        headless=True,
        min_scrolls=2,
        max_scrolls=3,
        visits=1,
    )

    assert result == "skipped"
