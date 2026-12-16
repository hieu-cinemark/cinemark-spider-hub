"""Tính tham số X-Dynosaur ở local (xem signature/README.md).

Đã gộp phần dùng chung sang `common.py` (16/12/2026) - `b64_custom`, `js_utf8`, bộ sinh số ngẫu nhiên và
công thức chèn khoá nay chỉ có một bản, dùng chung với `gnarly.py`, và `f8` là tham số chỗ gọi truyền vào
(client gọi `common.fresh_f8()` một lần cho mỗi danh tính và truyền cùng giá trị cho cả hai bộ ký; trước đây
mỗi module tự cache một `f8` riêng nên hai chữ ký của cùng một request khai hai dấu vân tay thiết bị khác
nhau). Đường chẩn đoán không truyền `f8` thì rơi về `common.session_value()`.

KHÔNG đổi thuật toán: sai một bit là TikTok trả 200 body rỗng. Hành vi từng byte được khoá bằng
tests/test_tiktok_signature_golden.py.
"""

from __future__ import annotations

import struct
import time

from social_crawler.constants.tiktok import (
    SIGNER_CANVAS,
    SIGNER_ENVCODE,
    SIGNER_SCM_SUB_VERSION,
    SIGNER_SCM_VERSION,
    SIGNER_VERSION,
)
from social_crawler.spiders.tiktok.signature.cipher import ChachaCipher
from social_crawler.spiders.tiktok.signature.common import (
    SignerRandom,
    b64_custom,
    calc_insert_pos,
    js_utf8,
    session_value,
)

__all__ = [
    "b64_custom",
    "build_payload",
    "calc_insert_pos",
    "encode_field",
    "encrypt_payload",
    "fnv1a",
    "gen_key",
    "get_X_Dynosaur",
    "get_x_dynosaur",
    "js_utf8",
    "session_value",
]

# Một bộ sinh số ngẫu nhiên riêng của bộ ký này (không trộn dòng với gnarly) - xem common.SignerRandom.
_RNG = SignerRandom()


def prng_init() -> None:
    """Nạp lại bộ sinh số ngẫu nhiên của X-Dynosaur từ đồng hồ hiện tại + 3 từ `secrets`."""
    _RNG.reset()


def prng_next_u32() -> int:
    """Một số 32-bit của bộ sinh số ngẫu nhiên (đơn vị của khoá mã hoá)."""
    return _RNG.next_u32()


def gen_key() -> tuple[list[int], bytes]:
    """Khoá của một chữ ký: (12 từ 32-bit, 48 byte little-endian). Xem common.SignerRandom.gen_key."""
    return _RNG.gen_key()


def fnv1a(text: str) -> int:
    """Băm chuỗi theo biến thể FNV mà webmssdk dùng cho X-Dynosaur - KHÔNG phải FNV-1a chuẩn.

    Hai chỗ khác FNV-1a chuẩn: offset basis là 2166136260 (chuẩn: 2166136261) và có thêm một phép nhân 33
    (mod 2^32) sau mỗi byte. Đây là hành vi đã khoá bằng token vàng - đừng "sửa cho đúng chuẩn", sửa là
    hỏng chữ ký. Giá trị tương ứng với vài đầu vào cố định được chốt ở tests/test_tiktok_signature_golden.py."""
    h = 2166136260
    for byte in js_utf8(text):
        h = (((h ^ byte) * 16777619) & 0xFFFFFFFF) * 33 & 0xFFFFFFFF
    return h


def encode_field(text, nonce=False) -> bytes:
    """Mã hoá một giá trị nguyên/chuỗi thành trường nhị phân của payload X-Dynosaur: mỗi ký tự UTF-16 đi
    qua một phép xor/cộng/xoay riêng, đệm cho đủ 4 byte, 2 byte cuối là độ dài.

    `nonce=True` là biến thể dùng cho trường 0x20 (checksum) - cùng khung nhưng hằng số khác."""
    text = str(text)
    raw = text.encode("utf-16-le", "surrogatepass")
    units = struct.unpack(f"<{len(raw) // 2}H", raw)
    out = bytearray(max(len(units), 4) + 2)
    for idx, ch in enumerate(units):
        if nonce:
            val = ((ch ^ (102 + idx)) + (idx & 0xAA)) ^ 0xA5
            val = (val << 1) + ((val << 1) >> 8)
            out[idx] = (val & 0xFF) ^ 0xBB
        else:
            val = ((ch ^ ((103 + idx) & 0xFF)) + ((idx & 0xAA) + 1)) & 0xFF
            val = (val << 2) | (val >> 6)
            out[idx] = (((val & 0xFF) ^ 0xBB) + 1) & 0xFF
    for idx in range(len(units), 4):
        out[idx] = 0xDD + idx
    out[-2:] = (len(units) & 0xFFFF).to_bytes(2, "big")
    return bytes(out)


def build_payload(query: str, user_agent: str = "", body: str = "", **kwargs) -> bytes:
    """Dựng payload nhị phân (bytes) của X-Dynosaur từ truy vấn (nếu truyền cả URL thì chỉ lấy phần sau dấu
    `?`), thời gian, mã môi trường và đường dẫn trang `url`/`referer` (đã bỏ scheme và query).
    `get_x_dynosaur` mã hoá payload này.

    msToken KHÔNG phải tham số ở đây: nó chỉ vào chữ ký qua chuỗi `query` mà chỗ gọi ghép sẵn trước khi
    gọi (xem client.TikTokClient._request_once)."""

    if query.startswith("http"):
        query = query.split("?", 1)[1] if "?" in query else query

    ts = int(kwargs.get("timestamp", time.time()))
    field8 = int(kwargs["f8"]) if "f8" in kwargs else session_value()
    canvas = kwargs.get("canvas", SIGNER_CANVAS)
    envcode = kwargs.get("envcode", SIGNER_ENVCODE)
    proof_result = str(kwargs.get("proof_result", "0"))

    page_url = kwargs.get("url", kwargs.get("referer", "www.tiktok.com/"))
    if "://" in page_url:
        page_url = page_url.split("://", 1)[1].split("?")[0]

    half = (ts >> 16) ^ (field8 >> 16) ^ (ts & 0xFFFF) ^ (field8 & 0xFFFF)
    field14 = ((envcode << 16) | half) & 0xFFFFFFFF

    fixed = bytes((94, 222, 223, 224, 0, 1))

    def pack_hash(value):
        return (value & 0xFFFFFFFF).to_bytes(4, "big")

    flag = kwargs.get("security_flag", 0)
    flag_32 = kwargs.get("flag_32", kwargs.get("fixed_32", kwargs.get("ixr", 0) + kwargs.get("ifr", 0)))
    flag_125 = kwargs.get("flag_125", kwargs.get("fixed_125", kwargs.get("txr", 0) + kwargs.get("tfr", 0)))

    def hash_value(name, text):
        return int(kwargs[name]) & 0xFFFFFFFF if name in kwargs else fnv1a(text)

    entries = [
        (0x20, fixed),
        (0x21, fixed),
        (0x22, fixed),
        (0x23, encode_field("0")),
        (0x24, encode_field(field14)),
        (0x25, encode_field(flag_32)),
        (0x26, encode_field(envcode)),
        (0x27, encode_field(ts)),
        (0x28, encode_field(proof_result)),
        (0x29, encode_field("0")),
        (0x2A, encode_field(kwargs.get("version", SIGNER_VERSION))),
        (0x2B, pack_hash(hash_value("body_hash", body))),
        (0x2C, encode_field(canvas)),
        (0x2D, encode_field("0")),
        (0x2E, pack_hash(hash_value("query_hash", query))),
        (0x2F, encode_field(flag_125)),
        (0x30, pack_hash(hash_value("ua_hash", user_agent))),
        (0x31, encode_field(kwargs.get("scm_version", SIGNER_SCM_VERSION))),
        (0x32, encode_field(kwargs.get("ex_scm_version", kwargs.get("scm_sub_version", SIGNER_SCM_SUB_VERSION)))),
        (0x33, encode_field(kwargs.get("ex_bundle_code", "0"))),
        (0x34, encode_field(field8)),
        (0x35, encode_field(page_url)),
        (0x36, encode_field(flag)),
        (0x37, encode_field("0")),
        (0x38, pack_hash(hash_value("proof_hash", kwargs.get("ex_bundle_proof", "")))),
    ]

    checksum = 0
    for _, value in entries:
        if len(value) > 1:
            checksum ^= value[1]
    entries[0] = (0x20, encode_field(checksum, nonce=True))

    payload = bytearray()
    for tag, value in entries:
        payload.append(tag)
        payload.extend(struct.pack(">H", len(value)) if len(value) < 0xFE01 else struct.pack(">I", len(value)))
        payload.extend(value)

    return bytes(payload)


def encrypt_payload(payload, key_words=None):
    """Mã hoá payload rồi đóng gói token: `0x4b` + bản mã + 48 byte khoá chèn vào giữa (vị trí suy ra từ tổng
    các byte), tất cả base64 theo bảng chữ cái riêng của TikTok."""
    if key_words is None:
        key_words, key_bytes = gen_key()
    else:
        key_words = [int(word) & 0xFFFFFFFF for word in key_words]
        if len(key_words) < 12:
            key_words.extend([0] * (12 - len(key_words)))
        elif len(key_words) > 12:
            key_words = key_words[:12]
        key_bytes = struct.pack("<12I", *key_words)
    cipher = ChachaCipher(key_words).encrypt(bytes(payload))
    position = calc_insert_pos(key_bytes, cipher)
    return b64_custom(b"\x4b" + cipher[:position] + key_bytes + cipher[position:])


def get_x_dynosaur(query, user_agent="", body="", **kwargs):
    """X-Dynosaur của một request: dựng payload (`build_payload`) rồi mã hoá (`encrypt_payload`).

    `kwargs` cho phép cố định `timestamp`/`f8`/`key_words` khi kiểm thử - đường crawl thật luôn truyền
    `f8` của danh tính để hai bộ ký của cùng request khai cùng một dấu vân tay thiết bị."""
    if "ms_token" in kwargs:
        raise TypeError("get_x_dynosaur() no longer accepts 'ms_token': append msToken to `query` before signing")

    return encrypt_payload(
        build_payload(query, user_agent, body, **kwargs),
        kwargs.get("key_words"),
    )


get_X_Dynosaur = get_x_dynosaur


if __name__ == "__main__":
    query = "aid=1988&app_name=tiktok_web"
    ua = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/152.0.0.0 Safari/537.36"
    )
    print(get_x_dynosaur(query, ua))
