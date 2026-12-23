"""Chia tổng số làn cho các nhóm cào chạy song song (proxy_settings: lanes_total, cài ở dashboard).

Bốn nhóm chia đều khi để 0 ("tự chia"): YouTube, đọc page Facebook không đăng nhập, kênh Threads không đăng nhập và TikTok.
Mặc định lanes_total = 16 nên mỗi nhóm 4 làn. Nhóm nào đặt số riêng (> 0) thì dùng số đó, không bị ảnh hưởng bởi tổng.
TikTok nằm trong phép chia (proxy_settings.tiktok_lanes, runtime/tiktok_slots.py): số job chạy cùng lúc đổi được ở dashboard,
tối đa TIKTOK_MAX_LANES (số worker đọc hàng đợi Redis của TikTok, cố định lúc khởi động; không phụ thuộc số partition Kafka). Facebook có tài khoản nên không nằm trong phép chia này: làn của nó gắn với
tài khoản và chỉ đổi khi khởi động (facebook_lanes (proxy_settings) trong runtime/lanes.py)."""

from __future__ import annotations

GROUPS = 4


def share(total: int) -> int:
    """Số làn của một nhóm khi để tự chia."""
    return max(1, int(total) // GROUPS)


def resolve(explicit: int, total: int) -> int:
    """`explicit` > 0: số người dùng đặt cho riêng nhóm; 0: phần chia đều của `total`."""
    return int(explicit) if int(explicit) > 0 else share(total)
