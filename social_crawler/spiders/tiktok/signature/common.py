"""Phần dùng chung của hai bộ ký TikTok (gnarly.py = X-Gnarly, dynosaur.py = X-Dynosaur).

Trước 16/12/2026 `b64_custom`, `js_utf8`, `prng_init`/`gen_key` và `calc_insert_pos` bị chép nguyên văn ở cả
hai module (AST giống hệt - so bằng `ast.dump`); chỉ có `cipher.py` là đã được gộp. Gộp nốt phần còn lại để
một chỗ sửa, và - quan trọng hơn - để `f8` (dấu vân tay thiết bị, xem `session_value`) chỉ còn ĐÚNG MỘT giá
trị dùng cho cả hai chữ ký. Trước đây mỗi module tự cache một `f8` riêng, nên trong CÙNG một request
X-Dynosaur và X-Gnarly khai hai dấu vân tay thiết bị khác nhau - một trình duyệt thật không bao giờ làm vậy.

KHÔNG đổi thuật toán ở đây: sai một bit là TikTok trả 200 body rỗng. Mọi thay đổi hành vi đều bị
`tests/test_tiktok_signature_golden.py` bắt (so với token sinh từ bản trước khi gộp).
"""

from __future__ import annotations

import base64
import math
import secrets
import struct
import time

# Bảng chữ cái base64 đã hoán vị của TikTok: "+" -> "c", "/" -> "P" (65 ký tự, "=" giữ nguyên vị trí cuối).
_B64_STD = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/="
_B64_ALT = "u09tbS3UvgDEe6r-ZVMXzLpsAohTn7mdINQlW412GqBjfYiyk8JORCF5/xKHwacP="
_B64_TABLE = str.maketrans(_B64_STD, _B64_ALT)


def b64_custom(data: bytes) -> str:
    """base64 chuẩn của `data` rồi dịch sang bảng chữ cái hoán vị của TikTok - chuỗi mà TikTok nhận trong
    query string (sau khi client urlencode tiếp, xem client.TikTokClient._request_once)."""
    return base64.b64encode(data).decode("latin-1").translate(_B64_TABLE)


def js_utf8(text) -> bytes:
    """Mã hoá chuỗi y như `TextEncoder` của JS: qua UTF-16 rồi UTF-8, thay ký tự lỗi bằng U+FFFD.

    Khác `str.encode("utf-8")` ở chỗ một cặp surrogate lẻ (ký tự ngoài BMP viết sai) được thay bằng "?"
    thay vì raise - chữ ký phải băm đúng chuỗi mà JS thật đã băm, không được chết vì dữ liệu bẩn."""
    text = str(text)
    return text.encode("utf-16-le", "surrogatepass").decode("utf-16-le", "replace").encode("utf-8")


class SignerRandom:
    """Bộ sinh số giả ngẫu nhiên của webmssdk: trạng thái 16 từ 32-bit (12 từ đầu cố định, từ 12 là đồng hồ
    mili giây, 3 từ cuối lấy từ `secrets`), sinh số thực 53-bit rồi nhân lên thành u32.

    Mỗi bộ ký giữ MỘT instance riêng (`gnarly._RNG`, `dynosaur._RNG`) để dòng số ngẫu nhiên của hai bộ ký
    không trộn vào nhau như trước khi gộp. Instance là state có thể thay đổi, nên chỉ dùng từ một thread tại
    một thời điểm - client hiện gọi ký qua `asyncio.to_thread` tuần tự, đúng điều kiện đó."""

    def __init__(self) -> None:
        self._state: list[int] | None = None
        self._pos = 0

    def reset(self) -> None:
        """Nạp lại trạng thái từ đồng hồ hiện tại + 3 từ ngẫu nhiên an toàn - gọi ở đầu mỗi "phiên" ký."""
        ts_ms = int(time.time() * 1000)
        self._state = [
            2517678443,
            2718276124,
            3212677781,
            2633865432,
            217618912,
            2931180889,
            1498001188,
            2157053261,
            211147047,
            185100057,
            2903579748,
            3732962506,
            0xFFFFFFFF & ts_ms,
            secrets.randbelow(4294967296),
            secrets.randbelow(4294967296),
            secrets.randbelow(4294967296),
        ]
        self._pos = 0

    def _next_float(self) -> float:
        """Một số thực trong [0, 1) dựng từ 53 bit của khối ChaCha (mỗi khối 8 vòng cho 8 số)."""
        if self._state is None:
            self.reset()
        block = _chacha_block(self._state, 8)
        hi = block[self._pos]
        lo = (block[self._pos + 8] & 0xFFFFFFF0) >> 11
        if self._pos == 7:
            self._state[12] = (self._state[12] + 1) & 0xFFFFFFFF
            self._pos = 0
        else:
            self._pos += 1
        return (hi + 4294967296 * lo) / (2**53)

    def next_u32(self) -> int:
        """Một số nguyên 32-bit - đơn vị của khoá mã hoá (`gen_key`)."""
        return int(self._next_float() * 4294967296)

    def gen_key(self) -> tuple[list[int], bytes]:
        """Khoá của một chữ ký: (12 từ 32-bit, 48 byte little-endian của chính 12 từ đó). Khoá được nhúng
        nguyên văn vào token nên TikTok giải mã được; nó chỉ cần ngẫu nhiên, không cần bí mật."""
        words = [self.next_u32() for _ in range(12)]
        raw = bytearray()
        for word in words:
            raw.extend(struct.pack("<I", word))
        return words, bytes(raw)


_f8_value: int | None = None


def fresh_f8() -> int:
    """Sinh một `f8` mới (dấu vân tay thiết bị) - client gọi một lần cho mỗi danh tính.

    Công thức giữ nguyên như bản cũ: mili giây hiện tại cộng hai số ngẫu nhiên, nhân 1000, lấy modulo
    2^31 - giá trị mà webmssdk đặt cho trường f8 của một phiên trình duyệt mới."""
    rng = secrets.SystemRandom()
    return math.floor(abs(((int(time.time() * 1000) + rng.random() + rng.random()) * 1000) % 2147483648))


def session_value() -> int:
    """`f8` mặc định của tiến trình - DÙNG CHUNG cho cả hai bộ ký (đó là lý do nó nằm ở đây, không phải mỗi
    module một bản như trước 16/12/2026).

    Chỉ là phương án dự phòng cho script chẩn đoán gọi signer trực tiếp: đường crawl thật luôn truyền
    `f8=fresh_f8()` của riêng client, vì `f8` là dấu vân tay *thiết bị* - để nó cố định suốt đời process
    nghĩa là mọi danh tính synthetic trông như cùng một máy."""
    global _f8_value
    if _f8_value is None:
        _f8_value = fresh_f8()
    return _f8_value


def calc_insert_pos(key_bytes: bytes, cipher_bytes: bytes) -> int:
    """Vị trí chèn 48 byte khoá vào giữa bản mã trong token: tổng các byte (mod len+1), tính lần lượt trên
    khoá rồi trên bản mã. Cùng công thức với `(sum(key) + sum(cipher)) % (len(cipher) + 1)` mà dynosaur dùng
    inline trước đây - test đối chiếu hai cách ở tests/test_tiktok_signature_golden.py."""
    pos = 0
    mod = len(cipher_bytes) + 1
    for byte in key_bytes:
        pos = (pos + byte) % mod
    for byte in cipher_bytes:
        pos = (pos + byte) % mod
    return pos


def _chacha_block(state: list[int], rounds: int) -> list[int]:
    """Khối ChaCha `rounds` vòng của `state` - chỉ dùng nội bộ cho bộ sinh số ngẫu nhiên (bộ mã hoá thật nằm
    ở cipher.ChachaCipher, số vòng suy ra từ khoá chứ không cố định 8)."""
    from social_crawler.spiders.tiktok.signature.cipher import ChachaCipher

    return ChachaCipher.block(state, rounds)
