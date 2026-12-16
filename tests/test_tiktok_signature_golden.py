"""Khoá hành vi của hai bộ ký TikTok (spiders/tiktok/signature/).

Vì sao có file này: signature/README.md và docs/FLOW.md đều ghi "sửa chữ ký xong phải so với bản cũ bằng đầu
vào cố định", nhưng tới 16/12/2026 repo KHÔNG có fixture vàng nào - chỉnh một bit trong payload là TikTok
trả 200 body rỗng, và triệu chứng đó trông y hệt "danh tính đã cũ" (client đổi proxy, tắt tài khoản) nên rất
khó lần ra. `fixtures/tiktok_signature_golden.json` giữ token sinh từ bản TRƯỚC khi gộp code dùng chung; mọi
thay đổi thuật toán (dù chỉ một phép xor) làm test này đỏ ngay.

Token vàng được sinh với `key_words`, `timestamp`, `f8` cố định nên hoàn toàn tất định - không có phần ngẫu
nhiên nào lọt vào phép so.
"""

from __future__ import annotations

import base64
import json
import struct
from pathlib import Path
from typing import Any

import pytest

from social_crawler.constants.tiktok import (
    SIGNER_CANVAS,
    SIGNER_ENVCODE,
    SIGNER_SCM_VERSION,
    SIGNER_VERSION,
)
from social_crawler.spiders.tiktok.signature import common, dynosaur, gnarly
from social_crawler.spiders.tiktok.signature.cipher import ChachaCipher

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "tiktok_signature_golden.json"
GOLDEN: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
KEY_WORDS: list[int] = GOLDEN["key_words"]
CASES: list[dict[str, Any]] = GOLDEN["cases"]

# Bảng chữ cái base64 hoán vị của TikTok: dịch ngược về bảng chuẩn để giải mã token.
_STD = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/="
_ALT = "u09tbS3UvgDEe6r-ZVMXzLpsAohTn7mdINQlW412GqBjfYiyk8JORCF5/xKHwacP="
_TO_STD = str.maketrans(_ALT, _STD)


# ------------------------------------------------------------------ tiện ích giải mã token


def _unwrap(token: str, key_words: list[int]) -> bytes:
    """Bỏ lớp đóng gói của token (base64 hoán vị, byte `0x4b`, 48 byte khoá chèn giữa) và giải mã -> payload
    nhị phân. Dùng chính `ChachaCipher` của production để phép giải mã không lệch với phép mã hoá."""
    raw = base64.b64decode(token.translate(_TO_STD))
    assert raw[0] == 0x4B, "token phải bắt đầu bằng 0x4b"
    body = raw[1:]
    key_bytes = struct.pack("<12I", *key_words)
    position = body.find(key_bytes)
    assert position >= 0, "không tìm thấy khoá trong token"
    cipher = body[:position] + body[position + len(key_bytes) :]
    return ChachaCipher(key_words).encrypt(cipher)


def _gnarly_fields(token: str) -> dict[int, bytes]:
    """Payload X-Gnarly -> {số trường: bytes giá trị}."""
    plain = _unwrap(token, KEY_WORDS)
    offset = 1
    fields: dict[int, bytes] = {}
    while offset < len(plain):
        idx = plain[offset]
        offset += 1
        if plain[offset] < 0xFE:
            length = struct.unpack(">H", plain[offset : offset + 2])[0]
            offset += 2
        else:
            length = struct.unpack(">I", plain[offset : offset + 4])[0]
            offset += 4
        fields[idx] = plain[offset : offset + length]
        offset += length
    assert offset == len(plain), "payload X-Gnarly phải parse vừa khít"
    return fields


def _dynosaur_tags(token: str) -> list[int]:
    """Danh sách tag trường của payload X-Dynosaur, theo đúng thứ tự đã ghi."""
    plain = _unwrap(token, KEY_WORDS)
    offset = 0
    tags: list[int] = []
    while offset < len(plain):
        tags.append(plain[offset])
        offset += 1
        if plain[offset] < 0xFE:
            length = struct.unpack(">H", plain[offset : offset + 2])[0]
            offset += 2
        else:
            length = struct.unpack(">I", plain[offset : offset + 4])[0]
            offset += 4
        offset += length
    assert offset == len(plain), "payload X-Dynosaur phải parse vừa khít"
    return tags


# ------------------------------------------------------------------ golden: không đổi thuật toán


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_gnarly_matches_golden_token(case: dict[str, Any]) -> None:
    """X-Gnarly phải sinh đúng token vàng cho cùng đầu vào cố định - đỏ ở đây nghĩa là thuật toán đã đổi."""
    token = gnarly.get_x_gnarly(
        case["query"],
        user_agent=case["user_agent"],
        body=case["body"],
        timestamp=case["timestamp"],
        f8=case["f8"],
        key_words=KEY_WORDS,
    )
    assert token == case["x_gnarly"]


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_dynosaur_matches_golden_token(case: dict[str, Any]) -> None:
    """X-Dynosaur phải sinh đúng token vàng cho cùng đầu vào cố định."""
    token = dynosaur.get_x_dynosaur(
        case["query"],
        case["user_agent"],
        case["body"],
        url=case["referer"],
        timestamp=case["timestamp"],
        f8=case["f8"],
        key_words=KEY_WORDS,
    )
    assert token == case["x_dynosaur"]


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_gnarly_payload_is_self_consistent(case: dict[str, Any]) -> None:
    """Hai trường checksum của X-Gnarly phải khớp lại khi tính từ chính payload đã giải mã - bắt lỗi "token
    vẫn dài đúng nhưng nội dung lệch" mà phép so token vàng đã bắt, ở mức nội dung.

    Chép lại đúng ngữ nghĩa của build_fields: trường 16 = XOR mọi trường 1..15 (trường chuỗi lấy 4 byte đầu),
    trường 0 = XOR mọi trường *nguyên* 1..16."""
    fields = _gnarly_fields(case["x_gnarly"])
    assert set(fields) == set(range(17)), "payload phải có đủ 17 trường (0..16)"

    string_indices = {3, 4, 5, 9, 10}  # md5 hex + chuỗi phiên bản
    chk_all = 0
    for index in range(1, 16):
        value = fields[index]
        chk_all ^= int.from_bytes(value[:4] if index in string_indices else value, "big")
    assert chk_all == int.from_bytes(fields[16], "big")

    chk_int = 0
    for index in range(1, 17):
        if index in string_indices:
            continue
        chk_int ^= int.from_bytes(fields[index], "big")
    assert chk_int == int.from_bytes(fields[0], "big")


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_gnarly_payload_carries_expected_inputs(case: dict[str, Any]) -> None:
    """Trường băm/thời gian trong payload phải đúng là của đầu vào đã truyền - chặn trường hợp code "chạy
    được" nhưng lặng lẽ băm chuỗi khác (chính là kiểu lỗi apply_variable_overrides bên Facebook/Threads)."""
    import hashlib

    fields = _gnarly_fields(case["x_gnarly"])
    assert fields[3].decode() == hashlib.md5(common.js_utf8(case["query"])).hexdigest()
    assert fields[4].decode() == hashlib.md5(common.js_utf8(case["body"])).hexdigest()
    assert fields[5].decode() == hashlib.md5(common.js_utf8(case["user_agent"])).hexdigest()
    assert int.from_bytes(fields[6], "big") == case["timestamp"]
    assert int.from_bytes(fields[8], "big") == case["f8"]
    assert fields[9].decode() == SIGNER_VERSION
    assert fields[10].decode() == SIGNER_SCM_VERSION
    assert int.from_bytes(fields[1], "big") == SIGNER_ENVCODE
    assert int.from_bytes(fields[7], "big") == SIGNER_CANVAS


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_dynosaur_payload_has_all_tags(case: dict[str, Any]) -> None:
    """X-Dynosaur phải có đủ 25 tag 0x20..0x38, đúng thứ tự - tag thiếu/lệch là 200 body rỗng."""
    tags = _dynosaur_tags(case["x_dynosaur"])
    assert tags == list(range(0x20, 0x39))


# ------------------------------------------------------------------ hai bộ ký phải khai CÙNG một f8


def test_both_signers_use_the_same_f8_when_passed() -> None:
    """`f8` là dấu vân tay thiết bị, có mặt trong payload của CẢ HAI chữ ký. Trước 16/12/2026 mỗi module tự
    cache một f8 ở cấp module, nên cùng một request mang hai dấu vân tay thiết bị khác nhau. Test này chốt
    rằng khi chỗ gọi truyền f8 (đường crawl luôn truyền), cả hai chữ ký dùng đúng giá trị đó."""
    f8 = 123456789
    query = "aid=1988&app_name=tiktok_web"
    gnarly_token = gnarly.get_x_gnarly(query, user_agent="UA", timestamp=1700000000, f8=f8, key_words=KEY_WORDS)
    dynosaur_token = dynosaur.get_x_dynosaur(
        query, "UA", url="www.tiktok.com/", timestamp=1700000000, f8=f8, key_words=KEY_WORDS
    )

    # X-Gnarly mang f8 như một trường số 4 byte big-endian.
    assert int.from_bytes(_gnarly_fields(gnarly_token)[8], "big") == f8
    # X-Dynosaur mã hoá f8 thành CHUỖI THẬP PHÂN qua `encode_field`, không phải 4 byte thô - nên phải giải mã
    # trường tag 0x34 rồi đọc ngược chuỗi đó ra.
    assert _dynosaur_f8(dynosaur_token) == f8


def _dynosaur_f8(token: str) -> int:
    """Giải trường tag 0x34 của payload X-Dynosaur (f8) về số nguyên.

    `build_payload` ghi `encode_field(field8)` - tức là các ký tự của CHUỖI THẬP PHÂN của f8, mỗi ký tự đi
    qua phép xor/cộng/xoay của `encode_field`, 2 byte cuối là số ký tự."""
    plain = _unwrap(token, KEY_WORDS)
    offset = 0
    field8_raw: bytes | None = None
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
        if tag == 0x34:
            field8_raw = value
        offset += length

    assert field8_raw is not None, "payload X-Dynosaur phải có tag 0x34"
    return int(_decode_field_text(field8_raw))


def _decode_field_text(value: bytes) -> str:
    """Nghịch đảo của `dynosaur.encode_field` (nhánh không `nonce`) về lại chuỗi gốc."""
    count = int.from_bytes(value[-2:], "big")
    chars = []
    for index in range(count):
        byte = value[index]
        byte = ((byte - 1) & 0xFF) ^ 0xBB
        val = ((byte >> 2) | (byte << 6)) & 0xFF
        val = (val - ((index & 0xAA) + 1)) & 0xFF
        chars.append(val ^ ((103 + index) & 0xFF))
    return "".join(chr(c) for c in chars)


def test_session_value_is_shared_between_signers() -> None:
    """Không truyền f8 thì cả hai dùng chung `common.session_value()` - không còn hai giá trị như trước
    (trước 16/12/2026 mỗi module cache riêng một f8, đo được lệch nhau ngay trong cùng một request)."""
    assert gnarly.session_value() == dynosaur.session_value() == common.session_value()

    f8_first = int.from_bytes(
        _gnarly_fields(gnarly.get_x_gnarly("q=1", user_agent="UA", timestamp=1, key_words=KEY_WORDS))[8], "big"
    )
    f8_second = int.from_bytes(
        _gnarly_fields(gnarly.get_x_gnarly("q=1", user_agent="UA", timestamp=2, key_words=KEY_WORDS))[8], "big"
    )
    # f8 mặc định cố định trong một tiến trình -> hai lần ký khác thời điểm vẫn cùng một giá trị.
    assert f8_first == f8_second == common.session_value()

    # Và chữ ký kia cũng phải ra đúng giá trị đó.
    assert _dynosaur_f8(dynosaur.get_x_dynosaur("q=1", "UA", url="www.tiktok.com/", key_words=KEY_WORDS)) == (
        common.session_value()
    )


def test_fresh_f8_differs_across_identities() -> None:
    """`common.fresh_f8()` sinh giá trị mới cho mỗi danh tính - không còn cảnh cả tiến trình dùng chung một
    dấu vân tay thiết bị suốt đời process.

    KHÔNG đòi mọi lần gọi tuyệt đối khác nhau: công thức cũ (giữ nguyên) lấy mili-giây hiện tại cộng hai số
    ngẫu nhiên rồi modulo 2^31, nên hai lần gọi trong CÙNG mili-giây vẫn có thể trùng (đo được: 19 giá trị
    khác nhau trên 20 lần gọi liên tiếp). Trong thực tế hai danh tính cách nhau hàng giây nên trùng là
    chuyện không xảy ra; điều phải chốt là giá trị không còn bị ghim cố định cho cả tiến trình."""
    values = {common.fresh_f8() for _ in range(20)}
    assert len(values) >= 15, f"phải gần như luôn sinh giá trị mới, chỉ thấy {len(values)}/20 giá trị"
    assert values != {common.session_value()}, "f8 mới không được trùng giá trị mặc định của tiến trình"


def test_fresh_f8_is_in_range() -> None:
    """Miền giá trị của f8 như bản cũ: modulo 2^31 (số nguyên không âm, 31 bit)."""
    for _ in range(50):
        value = common.fresh_f8()
        assert isinstance(value, int)
        assert 0 <= value < 2**31


# ------------------------------------------------------------------ thuật toán phụ trợ


def test_calc_insert_pos_matches_inline_formula() -> None:
    """`common.calc_insert_pos` (dùng cho X-Gnarly) và công thức inline của X-Dynosaur phải tương đương -
    hai bộ ký nhúng khoá ở cùng một logic vị trí, lệch là token không giải được."""
    import random

    for _ in range(200):
        key_words = [random.getrandbits(32) for _ in range(12)]
        key_bytes = struct.pack("<12I", *key_words)
        cipher = bytes(random.getrandbits(8) for _ in range(random.randint(0, 200)))
        expected = (sum(key_bytes) + sum(cipher)) % (len(cipher) + 1)
        assert common.calc_insert_pos(key_bytes, cipher) == expected


def test_fnv1a_is_the_locked_variant() -> None:
    """`fnv1a` là BIẾN THỂ của FNV (offset 2166136260, thêm phép nhân 33) chứ không phải FNV-1a chuẩn - giá
    trị dưới đây chốt đúng biến thể đang chạy để lần sau không ai "sửa cho đúng chuẩn" rồi làm hỏng chữ ký."""
    assert dynosaur.fnv1a("") == 2166136260
    assert dynosaur.fnv1a("aid=1988") == 699126511
    assert dynosaur.fnv1a("q=1") == 822374181

    def canonical_fnv1a(text: str) -> int:
        h = 2166136261
        for byte in common.js_utf8(text):
            h ^= byte
            h = (h * 16777619) & 0xFFFFFFFF
        return h

    assert dynosaur.fnv1a("aid=1988") != canonical_fnv1a("aid=1988"), "biến thể phải khác FNV-1a chuẩn"


def test_b64_tables_match_between_module_and_common() -> None:
    """Bảng chữ cái hoán vị chỉ còn một bản ở common.py; gnarly/dynosaur tái xuất đúng cùng hàm."""
    assert gnarly.b64_custom is common.b64_custom
    assert dynosaur.b64_custom is common.b64_custom
    assert common.b64_custom(bytes(range(64))) == common.b64_custom(bytes(range(64)))


def test_js_utf8_handles_lone_surrogate_like_javascript() -> None:
    """Chuỗi có cặp surrogate lẻ phải thay bằng ký tự lỗi thay vì raise (TextEncoder của JS) - chữ ký không
    được chết vì dữ liệu bẩn từ nội dung bài."""
    assert common.js_utf8("phim việt") == "phim việt".encode()
    lone = "\ud800"
    assert common.js_utf8(lone) == "\ufffd".encode()


def test_emoji_roundtrip_is_stable() -> None:
    """Ký tự ngoài BMP (emoji, chữ hiếm) mã hoá qua UTF-16 rồi UTF-8 phải giữ nguyên byte."""
    for text in ("🎬", "𝄞", "漢字", "₫"):
        assert common.js_utf8(text) == text.encode("utf-8")


# ------------------------------------------------------------------ không được nổ với dữ liệu bẩn


def test_signers_never_raise_on_arbitrary_input() -> None:
    """Một chữ ký hỏng phải là response rỗng của TikTok, không bao giờ là exception làm sập job giữa chừng -
    query string thật có thể chứa ký tự điều khiển, unicode, chuỗi rỗng hay rất dài."""
    import random
    import string

    alphabet = string.printable[:94] + "ăâđêôơưàáảãạ"
    for _ in range(100):
        query = "".join(random.choice(alphabet) for _ in range(random.randint(0, 400)))
        ua = random.choice(["", "UA", "Tiếng Việt ✓", random.choice(alphabet) * 10])
        referer = random.choice(["", "www.tiktok.com/", "https://www.tiktok.com/tag/x?a=1"])
        gnarly.get_x_gnarly(query, user_agent=ua, key_words=KEY_WORDS)
        dynosaur.get_x_dynosaur(query, ua, url=referer, key_words=KEY_WORDS)


def test_signature_changes_with_every_input_that_matters() -> None:
    """Băm phải thực sự phụ thuộc từng đầu vào quan trọng - trường hợp xấu nhất là mọi request ra cùng một
    chữ ký mà không ai nhận ra."""
    base_kwargs = {"user_agent": "UA", "timestamp": 1700000000, "f8": 5, "key_words": KEY_WORDS}
    baseline = gnarly.get_x_gnarly("q=1", **base_kwargs)

    assert gnarly.get_x_gnarly("q=2", **base_kwargs) != baseline, "query phải vào chữ ký"
    assert gnarly.get_x_gnarly("q=1", **{**base_kwargs, "user_agent": "UB"}) != baseline, "UA phải vào chữ ký"
    assert gnarly.get_x_gnarly("q=1", **{**base_kwargs, "body": "x"}) != baseline, "body phải vào chữ ký"
    assert gnarly.get_x_gnarly("q=1", **{**base_kwargs, "timestamp": 1700000001}) != baseline, "ts phải vào"
    assert gnarly.get_x_gnarly("q=1", **{**base_kwargs, "f8": 6}) != baseline, "f8 phải vào chữ ký"


# ------------------------------------------------------------------ đã bỏ tham số chết


@pytest.mark.parametrize("name", ["x_dynosaur", "ms_token"])
def test_gnarly_no_longer_takes_dead_parameters(name: str) -> None:
    """Tới 16/12/2026 `get_x_gnarly` nhận `x_dynosaur` và `ms_token` nhưng KHÔNG dùng chúng - đọc chữ ký hàm
    tưởng msToken được mix bên trong, thực ra chúng chỉ vào chữ ký qua chuỗi `query` chỗ gọi ghép sẵn. Đã bỏ
    hẳn hai tham số; test này chốt để chúng không âm thầm quay lại."""
    kwargs = {"user_agent": "UA", "timestamp": 1700000000, "f8": 5, "key_words": KEY_WORDS}
    with pytest.raises(TypeError):
        gnarly.get_x_gnarly("q=1", **{name: "X"}, **kwargs)


def test_dynosaur_no_longer_takes_dead_ms_token_parameter() -> None:
    """Cùng lý do với `get_x_gnarly`: tham số `ms_token` của `get_x_dynosaur` đã bị bỏ."""
    kwargs = {"url": "www.tiktok.com/", "timestamp": 1700000000, "f8": 5, "key_words": KEY_WORDS}
    with pytest.raises(TypeError):
        dynosaur.get_x_dynosaur("q=1", "UA", "", ms_token="REAL", **kwargs)


# ------------------------------------------------------------------ đóng gói token


def test_token_layout_is_stable() -> None:
    """Khung token: base64 hoán vị, byte đầu `0x4b`, 48 byte khoá chèn giữa bản mã. Sai khung là TikTok trả
    200 body rỗng dù payload đúng."""
    token = gnarly.get_x_gnarly("q=1", user_agent="UA", timestamp=1, f8=2, key_words=KEY_WORDS)
    raw = base64.b64decode(token.translate(_TO_STD))
    assert raw[0] == 0x4B
    assert struct.pack("<12I", *KEY_WORDS) in raw[1:]
    assert len(token) % 4 == 0, "phải là base64 hợp lệ (có padding)"


def test_token_is_url_encodable() -> None:
    """Token chứa "/" (bảng chữ cái riêng đổi "+" thành "c" nhưng giữ "/") nên chỗ gọi phải urlencode -
    nếu không, "/" bị hiểu là phân cách path và TikTok nhận query string khác với chuỗi đã ký."""
    from urllib.parse import quote, urlencode

    token = gnarly.get_x_gnarly("q=1", user_agent="UA", timestamp=1, f8=2, key_words=KEY_WORDS)
    encoded = urlencode([("X-Gnarly", token)], quote_via=quote)
    assert "/" not in encoded.split("=", 1)[1] or "%2F" in encoded
    assert encoded.startswith("X-Gnarly=")
