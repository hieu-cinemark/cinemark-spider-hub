"""Tích hợp bộ ký với client TikTok: một danh tính -> một `f8`, cả hai chữ ký của một request khai cùng nó.

Test ở đây đi qua ĐÚNG đường mà spider dùng (`TikTokCommentClient._request_once`) với session giả, rồi giải
mã hai chữ ký trong URL đã ký để đọc lại f8. Đó là chỗ thay đổi hành vi của 16/12/2026 nằm: trước đây hai bộ
ký tự cache f8 ở cấp module, nên X-Dynosaur và X-Gnarly của cùng một request mang hai dấu vân tay thiết bị
khác nhau và cả hai cố định suốt đời process.
"""

from __future__ import annotations

import base64
import struct
from typing import ClassVar
from urllib.parse import parse_qs, urlparse

import pytest

from social_crawler.spiders.tiktok import client as tiktok_client
from social_crawler.spiders.tiktok.client import TikTokClient
from social_crawler.spiders.tiktok.signature import common
from social_crawler.spiders.tiktok.signature.cipher import ChachaCipher

_STD = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/="
_ALT = "u09tbS3UvgDEe6r-ZVMXzLpsAohTn7mdINQlW412GqBjfYiyk8JORCF5/xKHwacP="
_TO_STD = str.maketrans(_ALT, _STD)


class _StubCache:
    """RedisCache giả: chỉ cần `get`/`set`/`incr`/`expire` trả rỗng cho đường synthetic."""

    def __getattr__(self, name):
        return lambda *args, **kwargs: None


class _FakeResponse:
    status_code = 200
    cookies: dict = {}  # noqa: RUF012
    content = b"{}"

    def json(self):
        return {"status_code": 0, "comments": []}


class _FakeSession:
    """Session curl_cffi giả - ghi lại URL đã ký của lần gọi thật (bỏ qua lần GET trang chủ lấy cookie)."""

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
def fake_session(monkeypatch):
    _FakeSession.instances = []
    monkeypatch.setattr(tiktok_client.curl_requests, "Session", _FakeSession)
    monkeypatch.setattr(tiktok_client, "get_setting", lambda key: "tiktok_us")
    monkeypatch.setattr(
        tiktok_client.proxy_provider,
        "lease_proxy",
        lambda key: {"host": "127.0.0.1", "port": 1, "username": "u", "password": "p"},
    )
    return _FakeSession


def _signed_query(client: TikTokClient) -> dict[str, str]:
    """Chạy một lần `_request_once` rồi trả query string đã ký của lần gọi thật cuối cùng."""
    client._request_once(
        "https://www.tiktok.com/api/comment/list/",
        {"aweme_id": "1", "count": "20", "cursor": "0"},
        referer="https://www.tiktok.com/@_/video/1",
    )
    # `client._session` là session curl_cffi (giả) của CHÍNH client này - không dùng instances[-1] vì test
    # tạo nhiều client và mỗi client một session.
    return {key: values[0] for key, values in parse_qs(urlparse(client._session.calls[-1]).query).items()}


def _session_f8(client: TikTokClient, signed_query: dict[str, str]) -> int:
    """Giá trị f8 mà client dùng - đọc từ chính payload X-Gnarly đã gửi lên TikTok."""
    return int.from_bytes(_gnarly_fields(signed_query["X-Gnarly"])[8], "big")


def _gnarly_fields(token: str) -> dict[int, bytes]:
    """Giải payload X-Gnarly trong token đã gửi lên TikTok -> {số trường: bytes giá trị}.

    Tự viết lại phép tách token thay vì dùng helper của test golden: test này phải bắt được cả trường hợp
    khung đóng gói đổi, nên nó không được phụ thuộc vào cùng một helper.
    """
    raw = base64.b64decode(token.translate(_TO_STD))
    assert raw[0] == 0x4B
    body = raw[1:]
    # Khoá 48 byte nằm đâu đó trong body - thử mọi offset, chỉ một offset giải ra payload parse vừa khít.
    for offset in range(len(body) - 48 + 1):
        key_bytes = body[offset : offset + 48]
        key_words = list(struct.unpack("<12I", key_bytes))
        cipher = body[:offset] + body[offset + 48 :]
        plain = ChachaCipher(key_words).encrypt(cipher)
        fields = _parse_gnarly(plain)
        if fields is not None:
            return fields
    raise AssertionError("không giải được X-Gnarly trong URL")


def _parse_gnarly(plain: bytes) -> dict[int, bytes] | None:
    """Parse payload X-Gnarly; None nếu không vừa khít (offset khoá sai)."""
    try:
        offset = 1
        fields: dict[int, bytes] = {}
        while offset < len(plain):
            index = plain[offset]
            offset += 1
            if plain[offset] < 0xFE:
                length = struct.unpack(">H", plain[offset : offset + 2])[0]
                offset += 2
            else:
                length = struct.unpack(">I", plain[offset : offset + 4])[0]
                offset += 4
            fields[index] = plain[offset : offset + length]
            offset += length
    except IndexError, struct.error:
        return None
    if offset != len(plain) or set(fields) != set(range(17)):
        return None
    return fields


def _dynosaur_f8(dynosaur_token: str) -> int:
    """Giải trường tag 0x34 (f8) của X-Dynosaur - giá trị đó được ghi dưới dạng CHUỖI THẬP PHÂN."""
    raw = base64.b64decode(dynosaur_token.translate(_TO_STD))[1:]
    for offset in range(len(raw) - 48 + 1):
        key_bytes = raw[offset : offset + 48]
        key_words = list(struct.unpack("<12I", key_bytes))
        plain = ChachaCipher(key_words).encrypt(raw[:offset] + raw[offset + 48 :])
        value = _dynosaur_field(plain, 0x34)
        if value is None:
            continue
        count = int.from_bytes(value[-2:], "big")
        chars = []
        for index in range(count):
            byte = ((value[index] - 1) & 0xFF) ^ 0xBB
            val = ((byte >> 2) | (byte << 6)) & 0xFF
            val = (val - ((index & 0xAA) + 1)) & 0xFF
            chars.append(val ^ ((103 + index) & 0xFF))
        text = "".join(chr(c) for c in chars)
        if text.isdigit():
            return int(text)
    raise AssertionError("không giải được tag 0x34 của X-Dynosaur")


def _dynosaur_field(plain: bytes, wanted: int) -> bytes | None:
    """Lấy giá trị của đúng một tag trong payload X-Dynosaur; None nếu payload không parse vừa khít."""
    try:
        offset = 0
        found: bytes | None = None
        while offset < len(plain):
            tag = plain[offset]
            offset += 1
            if plain[offset] < 0xFE:
                length = struct.unpack(">H", plain[offset : offset + 2])[0]
                offset += 2
            else:
                length = struct.unpack(">I", plain[offset : offset + 4])[0]
                offset += 4
            value = plain[offset : offset + length]
            offset += length
            if tag == wanted:
                found = value
    except IndexError, struct.error:
        return None
    if offset != len(plain):
        return None
    return found


def test_both_signatures_of_one_request_share_the_device_f8(fake_session):
    """Điều quan trọng nhất: X-Dynosaur và X-Gnarly của CÙNG một request phải khai cùng một f8."""
    client = TikTokClient(redis_cache=_StubCache(), synthetic=True, android=True)
    query = _signed_query(client)

    gnarly_f8 = _session_f8(client, query)
    dynosaur_f8 = _dynosaur_f8(query["X-Dynosaur"])

    assert dynosaur_f8 == gnarly_f8


def test_f8_is_owned_by_the_client_not_the_process(fake_session):
    """Hai danh tính (hai client) phải có hai dấu vân tay thiết bị khác nhau - trước đây cả tiến trình dùng
    chung một f8 nên mọi danh tính synthetic trông như cùng một máy."""
    first = TikTokClient(redis_cache=_StubCache(), synthetic=True, android=True)
    second = TikTokClient(redis_cache=_StubCache(), synthetic=True, android=True)

    assert first._f8 != second._f8
    assert first._f8 == _session_f8(first, _signed_query(first))
    assert second._f8 == _session_f8(second, _signed_query(second))


def test_f8_is_stable_across_requests_of_the_same_client(fake_session):
    """Trong một phiên, f8 phải giữ nguyên giữa các request (một trình duyệt thật không đổi dấu vân tay thiết
    bị giữa hai trang)."""
    client = TikTokClient(redis_cache=_StubCache(), synthetic=True, android=True)

    first_f8 = _session_f8(client, _signed_query(client))
    second_f8 = _session_f8(client, _signed_query(client))

    assert first_f8 == second_f8 == client._f8


def test_f8_is_not_the_module_level_default(fake_session):
    """f8 của client phải là giá trị riêng, không được rơi về `common.session_value()` của tiến trình - nếu
    rơi về thì lại quay đúng lỗi cũ (mọi danh tính cùng dấu vân tay)."""
    # Ép giá trị mặc định của tiến trình về một số dễ nhận biết trước khi tạo client.
    import social_crawler.spiders.tiktok.signature.common as signature_common

    signature_common._f8_value = 42
    client = TikTokClient(redis_cache=_StubCache(), synthetic=True, android=True)

    assert client._f8 != 42
    assert _session_f8(client, _signed_query(client)) != 42


def test_signed_url_still_carries_all_four_signature_parameters(fake_session):
    """Không được mất tham số nào trên đường ký: Dynosaur + msToken + X-Bogus + X-Gnarly."""
    client = TikTokClient(redis_cache=_StubCache(), synthetic=True, android=True)
    query = _signed_query(client)

    for name in ("X-Dynosaur", "msToken", "X-Bogus", "X-Gnarly"):
        assert name in query, f"thiếu {name} trong URL đã ký"
    assert query["X-Bogus"] == "1"
    assert len(query["msToken"]) == 107


def test_gnarly_signature_covers_the_dynosaur_appended_to_the_query(fake_session):
    """X-Gnarly phải băm chuỗi ĐÃ có X-Dynosaur và msToken (nếu không TikTok coi là chữ ký của query khác).

    Không so lại cả token vì trường timestamp của mỗi lần ký là giờ hiện tại; thay vào đó đọc trường 3 (md5
    của query string) trong payload đã gửi và so với md5 của đúng chuỗi có X-Dynosaur + msToken."""
    import hashlib

    client = TikTokClient(redis_cache=_StubCache(), synthetic=True, android=True)
    sent = _signed_query(client)

    # Lấy đúng chuỗi đã ký (mọi tham số trước X-Bogus/X-Gnarly), như client đã dựng.
    signed = urlparse(client._session.calls[-1]).query
    signed = signed[: signed.index("&X-Bogus=")]

    md5_in_payload = _gnarly_fields(sent["X-Gnarly"])[3].decode()
    assert md5_in_payload == hashlib.md5(common.js_utf8(signed)).hexdigest()
    # Chuỗi đã ký phải thực sự chứa X-Dynosaur và msToken (thứ tự: base, X-Dynosaur, msToken).
    assert "&X-Dynosaur=" in signed
    assert "&msToken=" in signed
    assert signed.index("&X-Dynosaur=") < signed.index("&msToken=")
