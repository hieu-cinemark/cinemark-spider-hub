"""Quyền sở hữu phiên Facebook theo MÁY (13/12/2026).

Mac và VPS dùng chung Redis của VPS qua đường hầm SSH (scripts/run_facebook_local.sh), nhưng một phiên Facebook vẫn chỉ được MỘT
máy dùng: máy thứ hai dựng lại phiên từ cookie DB cũ hơn cookie đã xoay sẽ phát lại cookie cũ và bị chuyển tới
/hacked-protection/. Cookie ghi về DB (accounts/cookie_db_sync.py) cũng chỉ được ghi khi phiên thuộc máy này hoặc chưa ai nhận.

Nguồn sự thật là cột `platform_accounts.session_host` trên D1 cinemark-config-db (dùng chung hai máy; khoá Redis không đủ vì một
số máy vẫn có thể chạy với Redis riêng). Máy nào thấy cột thuộc máy khác thì bỏ qua tài khoản (không đánh dấu chết, không
đặt khoá lỗi); thấy cột trống thì nhận về mình bằng một câu UPDATE nguyên tử rồi đọc lại để biết chủ thật. Chuyển phiên sang máy
khác bằng `python -m scripts.handoff_session` (ghi session_host của máy đích).

Redis chỉ là bộ nhớ đệm cục bộ: kết quả kiểm tra giữ OWNER_CACHE_FRESH_SECONDS để không đọc D1 ở mỗi job. D1 không trả lời được:
chỉ cho qua khi lần kiểm tra gần nhất (còn trong bộ nhớ đệm) đã cho biết chủ là máy này, ngược lại bỏ qua tài khoản. Cột chưa
được migrate: không có khoá (chạy như trước).

Tên máy: biến môi trường FACEBOOK_SESSION_HOST nếu có, không thì tên máy (socket.gethostname(), cùng giá trị trường `host` của
account_events). Đặt FACEBOOK_SESSION_HOST khi tên máy không ổn định hoặc hai máy trùng tên.
"""

from __future__ import annotations

import os
import socket
import time
from typing import Any

from social_crawler.core.logger import get_logger
from social_crawler.db import accounts as db_accounts
from social_crawler.db.d1 import D1Error

logger = get_logger(__name__)

# Bộ nhớ đệm cục bộ (Redis của máy này) của lần kiểm tra D1 gần nhất: {"owner": <máy>, "at": <epoch giây>}.
OWNER_CACHE_KEY_TMPL = "facebook:session_owner_cache:{account}"
OWNER_CACHE_FRESH_SECONDS = 60
_OWNER_CACHE_TTL_SECONDS = 86400
# Chỉ log "thuộc máy khác" / "không kiểm tra được" một lần mỗi giờ cho mỗi tài khoản, tránh log theo từng job.
_LOG_THROTTLE_KEY_TMPL = "facebook:session_owner_logged:{kind}:{account}"
_LOG_THROTTLE_SECONDS = 3600
# Key cũ (trước khi chuyển sang D1) - không còn đọc, chỉ để handoff dọn.
LEGACY_OWNER_KEY_TMPL = "facebook:session_owner:{account}"


def current_host() -> str:
    """Tên máy này dùng làm giá trị sở hữu: FACEBOOK_SESSION_HOST nếu đặt, không thì tên máy."""
    configured = os.getenv("FACEBOOK_SESSION_HOST", "").strip()
    if configured:
        return configured
    return socket.gethostname()


def is_owned_by_other(account_row: dict[str, Any], host: str | None = None) -> bool:
    """True khi dòng tài khoản (đã đọc từ D1, có trường session_host) thuộc máy khác. Chỉ so giá trị đã có, không đọc D1.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    my_host = host or current_host()
    owner = str(account_row.get("session_host") or "").strip()
    if not owner:
        return False
    return owner != my_host


def read_owner(account: str) -> str | None:
    """Máy sở hữu tài khoản theo D1 (không dùng bộ nhớ đệm), None khi chưa ai nhận. D1 lỗi thì raise D1Error.

    Args:
        account: Tài khoản dùng cho thao tác.
    """
    return db_accounts.get_session_host("facebook", account)


def claim_or_check(cache: Any, account: str, host: str | None = None) -> bool:
    """True khi máy này được dùng tài khoản: đã là chủ, hoặc chưa ai nhận thì nhận về mình (UPDATE nguyên tử trên D1).
    False khi tài khoản thuộc máy khác hoặc không xác nhận được (D1 lỗi) - chỗ gọi chỉ cần bỏ qua tài khoản, không được đánh
    dấu chết hay đặt khoá lỗi."""
    my_host = host or current_host()
    if not db_accounts.session_host_available():
        return True
    cache_key = OWNER_CACHE_KEY_TMPL.format(account=account)
    known = cache.get(cache_key)
    now = time.time()
    if isinstance(known, dict) and now - float(known.get("at", 0)) < OWNER_CACHE_FRESH_SECONDS:
        return _decide(cache, account, str(known.get("owner") or ""), my_host)

    try:
        owner = read_owner(account)
        if owner is None and db_accounts.session_host_available():
            db_accounts.claim_session_host("facebook", account, my_host)
            # Đọc lại để biết chủ thật: máy khác có thể vừa nhận trước một chút.
            owner = read_owner(account)
    except D1Error as exc:
        return _decide_when_d1_down(cache, account, known, my_host, exc)

    if not db_accounts.session_host_available():
        # Cột chưa migrate (phát hiện ngay trong lần gọi này): không khoá.
        return True
    if owner is None:
        return False
    cache.set(cache_key, {"owner": owner, "at": now}, ttl_seconds=_OWNER_CACHE_TTL_SECONDS)
    return _decide(cache, account, owner, my_host)


def forget_cached_owner(cache: Any, account: str) -> None:
    """Xoá bộ nhớ đệm chủ sở hữu của tài khoản (sau khi chuyển phiên) để lần kiểm tra sau đọc lại D1.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        account: Tài khoản dùng cho thao tác.
    """
    cache.delete(OWNER_CACHE_KEY_TMPL.format(account=account))


def _decide(cache: Any, account: str, owner: str, my_host: str) -> bool:
    """So chủ sở hữu với máy này; thuộc máy khác thì log (giới hạn tần suất) và trả False."""
    if owner == my_host:
        return True
    if _first_time_this_hour(cache, "other", account):
        logger.info("facebook_account_owned_by_other_host", account=account, owner=owner, host=my_host)
    return False


def _decide_when_d1_down(cache: Any, account: str, known: Any, my_host: str, exc: Exception) -> bool:
    """D1 không trả lời: chỉ cho qua khi lần kiểm tra gần nhất đã cho biết chủ là máy này, ngược lại bỏ qua tài khoản."""
    last_owner = ""
    if isinstance(known, dict):
        last_owner = str(known.get("owner") or "")
    allowed = last_owner == my_host
    if _first_time_this_hour(cache, "down", account):
        action = "skip_account"
        if allowed:
            action = "continue"
        logger.warning(
            "facebook_account_owner_check_failed",
            account=account,
            error=exc,
            last_known_owner=last_owner or None,
            action=action,
        )
    return allowed


def _first_time_this_hour(cache: Any, kind: str, account: str) -> bool:
    """True ở lần đầu tiên trong giờ này cho (loại, tài khoản) - để log không lặp theo từng job."""
    throttle_key = _LOG_THROTTLE_KEY_TMPL.format(kind=kind, account=account)
    return bool(cache.set_nx(throttle_key, 1, _LOG_THROTTLE_SECONDS))
