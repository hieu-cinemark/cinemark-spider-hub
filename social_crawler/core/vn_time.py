"""Mốc giờ duy nhất của hệ thống: "ngày" luôn là ngày dương lịch giờ Việt Nam (Asia/Ho_Chi_Minh, UTC+7).

Mọi khoá Redis theo ngày, hạn mức ngày, giờ yên lặng, "hôm nay" đều lấy từ đây - không dùng `date.today()` /
`datetime.now()` không múi giờ (giờ máy chạy khác nhau: VPS có thể là UTC, Mac là giờ VN). Timestamp lưu trữ vẫn là ISO UTC.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


def vn_now() -> datetime:
    """Thời điểm hiện tại theo giờ Việt Nam (có múi giờ)."""
    return datetime.now(VN_TZ)


def vn_today() -> date:
    """Ngày hôm nay theo giờ Việt Nam."""
    return vn_now().date()


def vn_day_key(moment: datetime | None = None) -> str:
    """Khoá ngày YYYY-MM-DD theo giờ Việt Nam của `moment` (mặc định bây giờ).

    `moment` không có múi giờ được coi là UTC.
    """
    if moment is None:
        return vn_today().isoformat()
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(VN_TZ).date().isoformat()
