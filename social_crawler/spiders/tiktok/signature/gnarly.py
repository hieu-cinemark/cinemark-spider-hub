"""Tính header X-Gnarly ở local (xem signature/README.md).

Đã gộp phần dùng chung sang `common.py` (16/12/2026) - `b64_custom`, `js_utf8`, bộ sinh số ngẫu nhiên, công
thức chèn khoá và `f8` nay chỉ có một bản, dùng chung với `dynosaur.py`. Trước đây mỗi module tự cache một
`f8`, nên hai chữ ký của CÙNG một request khai hai dấu vân tay thiết bị khác nhau - một trình duyệt thật
không bao giờ làm vậy.

KHÔNG đổi thuật toán: sai một bit là TikTok trả 200 body rỗng. Hành vi từng byte được khoá bằng
tests/test_tiktok_signature_golden.py.
"""

from __future__ import annotations

import hashlib
import struct
import time

from social_crawler.constants.tiktok import (
    SIGNER_CANVAS,
    SIGNER_ENVCODE,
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
    "build_fields",
    "calc_insert_pos",
    "gen_key",
    "get_X_Gnarly",
    "get_x_gnarly",
    "js_utf8",
    "pack_uint_be",
    "session_value",
]

# Một bộ sinh số ngẫu nhiên riêng của bộ ký này (không trộn dòng với dynosaur) - xem common.SignerRandom.
_RNG = SignerRandom()


def prng_init() -> None:
    """Nạp lại bộ sinh số ngẫu nhiên của X-Gnarly từ đồng hồ hiện tại + 3 từ `secrets`."""
    _RNG.reset()


def prng_next_u32() -> int:
    """Một số 32-bit của bộ sinh số ngẫu nhiên (đơn vị của khoá mã hoá)."""
    return _RNG.next_u32()


def gen_key() -> tuple[list[int], bytes]:
    """Khoá của một chữ ký: (12 từ 32-bit, 48 byte little-endian). Xem common.SignerRandom.gen_key."""
    return _RNG.gen_key()


def prng_shuffle(items: list[int], seed: int) -> None:
    """Xáo trộn `items` tại chỗ bằng bộ sinh số tuyến tính 32-bit - thứ tự trường trong payload X-Gnarly phụ
    thuộc `f8`, nên sai thứ tự là TikTok từ chối (200 body rỗng)."""
    state = int(seed) & 0xFFFFFFFF
    for i in range(len(items) - 1, 0, -1):
        state = (1664525 * state + 1013904223) & 0xFFFFFFFF
        j = (state * (i + 1)) // 4294967296
        items[i], items[j] = items[j], items[i]


def pack_uint_be(val: int) -> bytes:
    """Số 32-bit big-endian, hoặc chỉ 2 byte khi nhỏ hơn 0xFE01 (đánh dấu độ dài kiểu TLS: 2 byte là đủ cho
    giá trị nhỏ, còn 2 byte lớn thì đọc thành 4 byte)."""
    val = int(val) & 0xFFFFFFFF
    return struct.pack(">H", val) if val < 0xFE01 else struct.pack(">I", val)


def build_fields(
    query,
    body,
    ua,
    ts,
    f8,
    canvas=SIGNER_CANVAS,
    version=SIGNER_VERSION,
    scm_ver=SIGNER_SCM_VERSION,
    envcode=SIGNER_ENVCODE,
    flag=0,
    flag_32=0,
    flag_125=0,
    *,
    field15_mode=2,
    digests=None,
):
    """Dựng bảng trường (đánh số) của payload X-Gnarly: băm md5 của truy vấn, body và User-Agent (hoặc dùng
    `digests` truyền sẵn), thời gian, mã môi trường, các cờ, canvas và phiên bản webmssdk. `get_x_gnarly` mã
    hoá bảng này.

    Hai trường checksum bù nhau: `obj[16]` là XOR của mọi trường 1..15 (với trường chuỗi chỉ lấy 4 byte đầu),
    `obj[0]` là XOR của mọi trường *nguyên* 1..16."""
    digests = digests or {}

    def md5(name, text):
        value = digests.get(name)
        if value is None:
            return hashlib.md5(js_utf8(text)).hexdigest()
        return str(value)

    obj = {
        1: envcode,
        2: flag,
        3: md5("query", query),
        4: md5("body", body),
        5: md5("ua", ua),
        6: ts,
        7: canvas,
        8: f8,
        9: version,
        10: scm_ver,
        11: 1,
        12: flag_125,
        13: flag_32,
        14: (envcode << 16) | ((ts >> 16) ^ (f8 >> 16) ^ (ts & 0xFFFF) ^ (f8 & 0xFFFF)),
        15: (((((canvas if field15_mode == 2 else ts) & 0xFFFF) ^ (f8 >> 16)) & 0xFFFF) << 16)
        | ((ts & 0xFFFF) ^ (f8 & 0xFFFF)),
    }

    obj = {k: (v & 0xFFFFFFFF) if isinstance(v, int) else v for k, v in obj.items()}

    chk_all = 0
    for i in range(1, len(obj) + 1):
        v = obj[i]
        chk_all ^= v if isinstance(v, int) else int.from_bytes(js_utf8(v)[:4], "big")
    obj[len(obj) + 1] = chk_all

    chk_int = 0
    for i in range(1, len(obj) + 1):
        v = obj[i]
        if isinstance(v, int):
            chk_int ^= v
    obj[0] = chk_int

    order = list(range(len(obj)))
    prng_shuffle(order, f8)

    buf = bytearray([len(obj)])
    for idx in order:
        buf.append(idx)
        val = obj[idx]
        val_b = pack_uint_be(val) if isinstance(val, int) else js_utf8(val)
        buf.extend(pack_uint_be(len(val_b)))
        buf.extend(val_b)
    return bytes(buf)


def get_x_gnarly(query: str, user_agent: str = "", body: str = "", **kwargs) -> str:
    """Tính chuỗi header X-Gnarly cho một truy vấn: dựng payload bằng `build_fields` rồi mã hoá bằng
    `ChachaCipher`.

    X-Dynosaur và msToken KHÔNG phải tham số ở đây: chúng chỉ vào chữ ký qua chuỗi `query` mà chỗ gọi đã
    ghép sẵn trước khi gọi (xem client.TikTokClient._request_once).

    `kwargs` (`timestamp`, `f8`, `canvas`, `version`, `key_words`...) cho phép cố định phần ngẫu nhiên/thời
    gian khi kiểm thử; đường crawl thật luôn truyền `f8` của danh tính để hai bộ ký khai cùng dấu vân tay."""
    for removed in ("x_dynosaur", "ms_token"):
        if removed in kwargs:
            raise TypeError(
                f"get_x_gnarly() no longer accepts {removed!r}: append X-Dynosaur/msToken to `query` before signing"
            )

    ts = kwargs.get("timestamp", int(time.time()))
    f8 = int(kwargs["f8"]) if "f8" in kwargs else session_value()
    flag = kwargs.get("security_flag", 0)
    envcode = kwargs.get("envcode", SIGNER_ENVCODE)
    flag_32 = kwargs.get("flag_32", kwargs.get("fixed_32", kwargs.get("ixr", 0) + kwargs.get("ifr", 0)))
    flag_125 = kwargs.get("flag_125", kwargs.get("fixed_125", kwargs.get("txr", 0) + kwargs.get("tfr", 0)))
    canvas = kwargs.get("canvas", SIGNER_CANVAS)
    version = kwargs.get("version", SIGNER_VERSION)
    scm_ver = kwargs.get("scm_version", SIGNER_SCM_VERSION)

    payload = build_fields(
        query=query,
        body=body,
        ua=user_agent,
        ts=ts,
        f8=f8,
        canvas=canvas,
        version=version,
        scm_ver=scm_ver,
        envcode=envcode,
        field15_mode=kwargs.get("field15_mode", 2),
        digests=kwargs.get("digests"),
        flag=flag,
        flag_32=flag_32,
        flag_125=flag_125,
    )
    if kwargs.get("key_words") is None:
        key_words, key_bytes = gen_key()
    else:
        key_words = [int(word) & 0xFFFFFFFF for word in kwargs["key_words"]]
        if len(key_words) < 12:
            key_words.extend([0] * (12 - len(key_words)))
        elif len(key_words) > 12:
            key_words = key_words[:12]
        key_bytes = struct.pack("<12I", *key_words)

    cipher = ChachaCipher(key_words).encrypt(payload)
    position = calc_insert_pos(key_bytes, cipher)

    packed = cipher[:position] + key_bytes + cipher[position:]
    return b64_custom(b"\x4b" + packed)


get_X_Gnarly = get_x_gnarly


if __name__ == "__main__":
    query = "aid=1988&app_name=tiktok_web"
    ua = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/152.0.0.0 Safari/537.36"
    )
    print(get_x_gnarly(query, user_agent=ua))
