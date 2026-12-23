"""Dòng thời gian theo tài khoản (04/11/2026): tài khoản chết thì đọc lại được chuyện gì đã xảy ra, theo thứ tự.

Không có khoá ngoại tới platform_accounts: dòng tài khoản bị xoá thì lịch sử vẫn còn. Ghi lỗi không bao giờ làm hỏng việc đang
chạy. Không bao giờ truyền giá trị cookie/token/mật khẩu vào `details`.
"""

from __future__ import annotations

import json
import socket
from typing import Any

from social_crawler.core.logger import get_logger
from social_crawler.db import d1

logger = get_logger(__name__)


# Tên máy ghi sự kiện (Mac hay VPS) - Mac và VPS dùng chung DB nhưng mỗi máy một Redis, nên khi tài khoản bị checkpoint/đăng xuất
# phải biết máy nào đang dùng nó lúc đó (27/11/2026). `host` do chỗ gọi truyền vào thì được giữ nguyên.
HOST = socket.gethostname()


def _sql_record_event(platform: str, key: str, event: str, details: dict[str, Any]) -> None:
    """Ghi nhận sự kiện."""
    d1.query(
        "INSERT INTO account_events (at, platform, account_key, event, details) VALUES (?, ?, ?, ?, ?)",
        [d1.iso(), platform, key, event, json.dumps(details, default=str, ensure_ascii=False)],
    )


def record(platform: str, account_key: str | None, event: str, **details: Any) -> None:
    """Ghi sự kiện vòng đời tài khoản vào kho cấu hình."""
    key = (account_key or "").strip().lower()
    if not key:
        return
    details.setdefault("host", HOST)
    try:
        _sql_record_event(platform, key, event, details)
    except (d1.D1Error, TypeError) as exc:
        logger.warning("account_event_write_failed", event_name=event, error_type=type(exc).__name__)


def timeline(platform: str, keys: list[str], *, limit: int = 200) -> list[dict[str, Any]]:
    """Cũ trước, mới sau. Một tài khoản có thể được ghi theo email hoặc account_id nên nhận nhiều key."""
    rows = d1.query(
        "SELECT at, account_key, event, details FROM account_events "
        "WHERE platform = ? AND account_key IN (SELECT value FROM json_each(?)) ORDER BY at DESC, id DESC LIMIT ?",
        [platform, json.dumps([key.strip().lower() for key in keys if key]), limit],
    )
    return list(reversed([{**row, "details": d1.json_value(row["details"]) or {}} for row in rows]))
