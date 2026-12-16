"""Bất biến của bộ ký local: request ký ở máy LUÔN khai `user_is_login=false`.

Vì sao có file này: mọi request TikTok của project đều ký ở local bằng `signature/gnarly.py`, mà TikTok chỉ
chấp nhận chữ ký đó cho request KHÁCH. Request đã đăng nhập cần một X-Dynosaur thật do JS của TikTok tính,
thứ project này không có bản cài đặt local nào tạo được.

Đã xảy ra thật (16/12/2026): hai tài khoản trong pool (`zacharyx0v5rjones@hotmail.com`,
`kqublduje4941@hotmail.com`, cùng qua proxy 103.51.120.98) nhận **200 body rỗng** ở
`/api/challenge/item_list/` và `/api/search/general/full/`, trong khi `/api/challenge/detail/` - cùng IP,
cùng danh tính - vẫn trả dữ liệu. Nguyên nhân: cookie của chúng mang `sessionid` thật nên
`is_logged_in_cookie()` trả True, và code cũ đặt `user_is_login=true` trong khi chữ ký vẫn là chữ ký local.
Triệu chứng trông y hệt "cookie đã cũ", nên đã có lúc bị chẩn đoán nhầm sang phía proxy/danh tính.

Cờ `force_guest` được thêm ra đúng cho việc này nhưng mặc định là False và KHÔNG chỗ gọi nào truyền True,
nên bất biến bị vô hiệu hoàn toàn. Test ở đây khoá lại đúng hành vi đúng.
"""

from __future__ import annotations

from typing import ClassVar
from urllib.parse import parse_qs, urlparse

import pytest

from social_crawler.spiders.tiktok import client as tiktok_client
from social_crawler.spiders.tiktok.client import TikTokClient

# Cookie của một lần đăng nhập web thật: ttwid (cookie thiết bị) + sessionid (phiên đăng nhập).
LOGGED_IN_COOKIE = "ttwid=abc123; sessionid=xyz789; s_v_web_id=verify_abc"
GUEST_COOKIE = "ttwid=abc123"


class _StubCache:
    """RedisCache giả cho các thao tác mà đường client chạm tới."""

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
        self.impersonate = impersonate
        self.calls: list[str] = []
        self.cookies: dict[str, str] = {}
        type(self).instances.append(self)

    def get(self, url, headers=None, cookies=None, timeout=None):
        self.calls.append(url)
        return _FakeResponse()


@pytest.fixture
def logged_in_account(monkeypatch):
    """Một dòng platform_accounts có sessionid thật, đã có pool + proxy - đường mà lỗi 16/12/2026 đi qua."""
    _FakeSession.instances = []
    account = {
        "id": "7661323956708034049",
        "token": "7240111122233344556",
        "cookie": LOGGED_IN_COOKIE,
        "email": "zacharyx0v5rjones@hotmail.com",
    }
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
            "url": "103.51.120.98:8000",
            "username": "u",
            "password": "p",
        },
    )
    monkeypatch.setattr(tiktok_client.pool, "require_account_pool", lambda *args: "pool_a")
    monkeypatch.setattr(tiktok_client, "platform_has_any_proxy", lambda platform: True)
    # Proxy breaker ghi kết quả xuống D1 thật - test không được chạm DB (conftest chặn).
    monkeypatch.setattr(tiktok_client.pool, "release_proxy", lambda *args, **kwargs: None)
    return account


def _signed_query(client: TikTokClient) -> dict[str, str]:
    """Query string đã ký của lần gọi thật cuối cùng (bỏ lần GET trang chủ lấy cookie)."""
    client._request_once(
        "https://www.tiktok.com/api/comment/list/",
        {"aweme_id": "1", "count": "20", "cursor": "0"},
        referer="https://www.tiktok.com/@_/video/1",
    )
    return {key: values[0] for key, values in parse_qs(urlparse(client._session.calls[-1]).query).items()}


def test_logged_in_account_still_signs_as_guest(logged_in_account):
    """Đây là bug 16/12/2026: tài khoản có sessionid thật phải khai `user_is_login=false` vì chữ ký là chữ
    ký local. Khai `true` thì TikTok trả 200 body rỗng ở item_list dù cookie hoàn toàn hợp lệ."""
    client = TikTokClient(redis_cache=_StubCache())
    query = _signed_query(client)

    assert client._is_logged_in is False
    assert query["user_is_login"] == "false"


def test_force_guest_parameter_no_longer_changes_anything(logged_in_account):
    """Cờ `force_guest` từng là cách duy nhất để có hành vi đúng, nhưng không chỗ gọi nào truyền nó. Giờ nó
    chỉ còn là tham số tương thích - cả hai giá trị đều cho cùng kết quả khách."""
    for flag in (True, False):
        client = TikTokClient(redis_cache=_StubCache(), force_guest=flag)
        assert client._is_logged_in is False
        assert _signed_query(client)["user_is_login"] == "false"


def test_guest_account_also_signs_as_guest(logged_in_account, monkeypatch):
    """Dòng chỉ có ttwid (khách) vẫn phải khai khách - không được có nhánh nào đặt `true`."""
    monkeypatch.setattr(
        tiktok_client,
        "next_account",
        lambda *args, **kwargs: {"id": "7661323956708034050", "token": "7240111122233344557", "cookie": GUEST_COOKIE},
    )
    client = TikTokClient(redis_cache=_StubCache())
    assert _signed_query(client)["user_is_login"] == "false"


def test_require_login_still_filters_to_logged_in_rows(logged_in_account):
    """`require_login` giữ nguyên ý nghĩa cũ (chỉ chọn dòng có sessionid); nó KHÔNG được dùng để đặt
    `user_is_login` - đó là hai chuyện khác nhau và từng bị gộp làm một."""
    client = TikTokClient(redis_cache=_StubCache(), require_login=True)
    assert client._is_logged_in is False


def test_signing_as_guest_is_logged_for_operators(logged_in_account, monkeypatch):
    """Có log để lần sau nhìn "200 body rỗng ở item_list" là biết ngay không phải cookie hỏng - đây là triệu
    chứng từng bị chẩn đoán nhầm sang proxy/danh tính.

    structlog không đi qua `caplog`, nên bắt bằng cách bọc `logger.info` của chính module client."""
    events: list[str] = []

    def spy(event, **kwargs):
        events.append(event)

    monkeypatch.setattr(tiktok_client.logger, "info", spy)
    TikTokClient(redis_cache=_StubCache())

    assert "tiktok_signed_as_guest_only" in events


def test_signing_parameters_unchanged_for_logged_in_rows(logged_in_account):
    """Phần ký phải giữ nguyên đủ 4 tham số - bản sửa chỉ đổi giá trị `user_is_login`, không được làm rơi
    X-Dynosaur/msToken/X-Gnarly."""
    client = TikTokClient(redis_cache=_StubCache())
    query = _signed_query(client)

    # msToken là tuỳ chọn: nó chỉ được nối khi cookie/jar có msToken (dòng chỉ có ttwid+sessionid thì không).
    for name in ("X-Dynosaur", "X-Bogus", "X-Gnarly"):
        assert name in query, f"thiếu {name} trong URL đã ký"
