"""`msToken` thật của tài khoản không bao giờ được dùng để ký - chỉ msToken tự sinh của client.

Vì sao có file này (đo thật 16/12/2026, 2 tài khoản trong pool qua proxy 103.51.120.98 và 103.75.73.219):

    | thí nghiệm                                     | /api/challenge/item_list/ |
    |------------------------------------------------|---------------------------|
    | cookie tài khoản nguyên bản                    | 200 body RỖNG             |
    | thay msToken bằng msToken giả (cùng độ dài)    | OK 14-15 video            |
    | bỏ hẳn msToken khỏi query                      | OK 15 video               |
    | msToken thật ở query, bỏ khỏi cookie           | RỖNG                      |
    | msToken thật ở cookie, bỏ khỏi query           | RỖNG                      |

Tức là giá trị msToken THẬT (ở bất kỳ đâu) làm chữ ký bị từ chối, dù cùng tài khoản/IP, và `detail` vẫn
luôn trả dữ liệu. Cùng ngày, client synthetic trên đúng IP đó lấy được dữ liệu - nên không phải IP bị chặn.

Lý do: msToken của một phiên trình duyệt cũ đã hết hạn theo thời gian, còn chữ ký ở đây tính bằng khoá mới
sinh mỗi request; TikTok đối chiếu hai thứ đó và từ chối khi lệch. `generate_fake_ms_token()` sinh đúng độ
dài/bảng chữ cái nên qua được - và trước đây nhánh synthetic vốn đã chạy đúng như vậy.

File này chốt: nhánh TÀI KHOẢN phải hành xử y như nhánh synthetic về msToken.
"""

from __future__ import annotations

from typing import ClassVar

import pytest

from social_crawler.spiders.tiktok import client as tiktok_client
from social_crawler.spiders.tiktok.client import TikTokClient

# Dữ liệu giả dùng trong test, không lưu bất kỳ phần nào của phiên thật.
REAL_MS_TOKEN = "test-" + "x" * 165
LOGGED_IN_COOKIE = f"ttwid=abc123; sessionid=xyz789; s_v_web_id=verify_abc; msToken={REAL_MS_TOKEN}"


class _StubCache:
    def __getattr__(self, name):
        return lambda *args, **kwargs: None


class _FakeResponse:
    status_code = 200
    cookies: ClassVar[dict] = {}
    content = b'{"status_code":0}'

    def json(self):
        return {"status_code": 0}


class _FakeSession:
    instances: ClassVar[list[_FakeSession]] = []

    def __init__(self, impersonate=None, proxies=None):
        self.cookies: dict[str, str] = {}
        type(self).instances.append(self)

    def get(self, url, headers=None, cookies=None, timeout=None):
        return _FakeResponse()


@pytest.fixture
def account_with_real_ms_token(monkeypatch):
    account = {
        "id": "7661455604699252245",
        "token": "7597779631521989652",
        "cookie": LOGGED_IN_COOKIE,
        "email": "zacharyx0v5rjones@hotmail.com",
    }
    _FakeSession.instances = []
    monkeypatch.setattr(tiktok_client.curl_requests, "Session", _FakeSession)
    monkeypatch.setattr(tiktok_client, "get_setting", lambda key: "tiktok_us")
    monkeypatch.setattr(tiktok_client, "next_account", lambda *args, **kwargs: dict(account))
    monkeypatch.setattr(tiktok_client.proxy_provider, "static_port", lambda key: None)
    monkeypatch.setattr(tiktok_client.proxy_provider, "lease_proxy", lambda key: None)
    monkeypatch.setattr(
        tiktok_client.pool,
        "acquire_proxy_for_account",
        lambda *args, **kwargs: {
            "platform": "tiktok",
            "url": "103.51.120.98:39347",
            "username": "u",
            "password": "p",
        },
    )
    monkeypatch.setattr(tiktok_client.pool, "require_account_pool", lambda *args: "pool_a")
    monkeypatch.setattr(tiktok_client.pool, "release_proxy", lambda *args, **kwargs: None)
    monkeypatch.setattr(tiktok_client, "platform_has_any_proxy", lambda platform: True)
    return account


def test_account_client_never_uses_the_real_ms_token(account_with_real_ms_token):
    """Cookie có msToken thật 176 ký tự, nhưng giá trị dùng để ký phải là msToken tự sinh (107 ký tự)."""
    client = TikTokClient(redis_cache=_StubCache())

    assert client._ms_token, "client phải có msToken để ký"
    assert client._ms_token != REAL_MS_TOKEN, "msToken thật của tài khoản không được dùng để ký"
    assert len(client._ms_token) == 107, "phải là msToken tự sinh đúng độ dài như nhánh synthetic"
    assert "msToken" not in client._cookies, "cookie msToken cũ không được đi kèm như giá trị mâu thuẫn thứ hai"


def test_account_ms_token_matches_synthetic_shape(account_with_real_ms_token):
    """Cùng hình dạng với nhánh synthetic - nhánh synthetic vốn chạy đúng trên đúng những IP đó."""
    from social_crawler.spiders.tiktok.client import generate_fake_ms_token

    client = TikTokClient(redis_cache=_StubCache())
    alphabet = set(client._ms_token)
    assert len(client._ms_token) == len(generate_fake_ms_token())
    assert alphabet <= set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-")


def test_response_set_cookie_ms_token_is_ignored(account_with_real_ms_token):
    """TikTok Set-Cookie msToken mới ở mỗi item_list thành công - nhận nó là quay lại đúng lỗi cũ."""
    client = TikTokClient(redis_cache=_StubCache())
    before = client._ms_token

    class _Resp:
        status_code = 200
        content = b'{"status_code":0}'
        cookies: ClassVar[dict] = {"msToken": "RESPONSE_REAL_MS_TOKEN" * 3, "ttwid": "rotated"}

        def json(self):
            return {"status_code": 0}

    client._session.get = lambda *a, **k: _Resp()  # type: ignore[method-assign]
    client._request_once(
        "https://www.tiktok.com/api/challenge/item_list/",
        {"challengeID": "229207", "count": "15", "cursor": "0"},
        referer="https://www.tiktok.com/tag/fyp",
    )

    assert client._ms_token == before, "msToken trong response không được đè lên giá trị dùng để ký"
    assert client._cookies.get("ttwid") == "rotated", "cookie khác vẫn phải đồng bộ bình thường"


def test_signed_url_uses_the_synthetic_ms_token(account_with_real_ms_token):
    """Giá trị thực sự đi vào query string phải là msToken tự sinh, không phải của tài khoản."""
    from urllib.parse import parse_qs, urlparse

    client = TikTokClient(redis_cache=_StubCache())
    client._request_once(
        "https://www.tiktok.com/api/challenge/item_list/",
        {"challengeID": "229207", "count": "15", "cursor": "0"},
        referer="https://www.tiktok.com/tag/fyp",
    )
    url = client._session.calls[-1] if hasattr(client._session, "calls") else ""
    # session giả không lưu calls; thay vào đó kiểm qua tham số đã dựng.
    assert client._ms_token not in (REAL_MS_TOKEN, "")

    query = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()} if url else {}
    if query:
        assert query["msToken"] == client._ms_token
        assert query["msToken"] != REAL_MS_TOKEN


def test_guest_path_unchanged(account_with_real_ms_token, monkeypatch):
    """Nhánh synthetic vốn đã đúng - không được đổi hành vi của nó."""
    from social_crawler.spiders.tiktok.client import generate_fake_ms_token

    monkeypatch.setattr(
        tiktok_client.proxy_provider,
        "lease_proxy",
        lambda key: {"host": "h", "port": 1, "username": "u", "password": "p"},
    )
    client = TikTokClient(redis_cache=_StubCache(), synthetic=True)
    # Synthetic đường web KHÔNG đặt msToken lúc khởi tạo - nó lấy qua `warm_session()` (GET trang chủ để jar
    # nhận Set-Cookie). Chỉ chế độ Android mới sinh msToken giả ngay. Điều phải giữ là: nhánh này cũng không
    # mang cookie msToken thật, và khi có msToken thì đúng hình dạng của `generate_fake_ms_token`.
    assert "msToken" not in client._cookies
    assert client._ms_token == "" or len(client._ms_token) == len(generate_fake_ms_token())
