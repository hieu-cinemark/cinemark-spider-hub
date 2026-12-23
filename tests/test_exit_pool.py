"""ExitPool: chọn lối ra, đếm lần chặn, cooldown trong bộ nhớ và trong Redis giả."""

from social_crawler.runtime.exit_pool import Exit, ExitPool


class FakeCache:
    def __init__(self):
        self.store = {}

    def get(self, key):
        return self.store.get(key)

    def set(self, key, value, ttl_seconds=None):
        self.store[key] = value

    def delete(self, key):
        self.store.pop(key, None)


def _pool(**kwargs):
    exits = [Exit("1", "http://a"), Exit("2", "http://b")]
    options = {
        "strikes": lambda: 2,
        "cooldown_seconds": lambda: 60,
        "cooldown_key": "cd:{key}",
        "strikes_key": "st:{key}",
    }
    options.update(kwargs)
    return ExitPool("test", lambda: exits, **options), exits


def test_blocked_needs_enough_strikes_then_cools_down():
    pool, exits = _pool()
    cache = FakeCache()
    assert pool.report(cache, exits[0], blocked=True) is False
    assert pool.report(cache, exits[0], blocked=False) is False  # lần sạch xoá bộ đếm
    assert pool.report(cache, exits[0], blocked=True) is False
    assert pool.report(cache, exits[0], blocked=True) is True
    assert cache.get("cd:1")
    assert cache.get("st:1") is None


def test_immediate_cools_down_on_first_strike():
    pool, exits = _pool()
    cache = FakeCache()
    assert pool.report(cache, exits[1], blocked=True, status="rate_limited", immediate=True) is True
    assert cache.get("cd:2") == "rate_limited"


def test_pick_skips_cooldown_and_rotates_from_start():
    pool, exits = _pool()
    cache = FakeCache()
    assert pool.pick(cache).key == "1"
    assert pool.pick(cache, start=1).key == "2"
    pool.cooldown(cache, exits[0])
    assert pool.pick(cache).key == "2"
    pool.cooldown(cache, exits[1])
    assert pool.pick(cache) is None


def test_pick_respects_accept():
    pool, _ = _pool()
    assert pool.pick(FakeCache(), accept=lambda e: e.key == "2").key == "2"


def test_memory_pool_does_not_need_cache():
    pool, exits = _pool(persist=False, strikes_key=None)
    pool.cooldown(None, exits[0])
    assert pool.in_cooldown(None, exits[0])
    assert [e.key for e in pool.available(None)] == ["2"]
    pool.reset()
    assert not pool.in_cooldown(None, exits[0])
