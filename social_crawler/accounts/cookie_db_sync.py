"""Ghi cookie Facebook đã xoay về DB (27/11/2026).

Facebook cấp cookie mới (xoay `xs`, `fr`...) trong lúc cào. Trước đây chúng chỉ nằm ở Redis của MÁY ĐANG CHẠY, còn cột `cookie`
trong DB giữ nguyên bản nhập ban đầu. Mac và VPS dùng chung DB nhưng mỗi máy một Redis, nên máy thứ hai dựng phiên từ cookie
gốc đã cũ trong khi máy thứ nhất đã có cookie mới: Facebook thấy cookie cũ bị phát lại nên đăng xuất/checkpoint.

Giờ cookie mới được ghi về cột `cookie` (giữ nguyên `useragent=<base64>`), nên máy nào dựng phiên từ DB cũng lấy bản mới nhất.
Chỉ ghi cột cookie, không đụng `updated_at`: spider-hub coi `updated_at` mới là "đã có cookie mới" cho tài khoản đã chết, còn đây
chỉ là cookie của phiên đang sống. Hạn chế một lần ghi mỗi SYNC_INTERVAL_SECONDS cho mỗi tài khoản (hạn mức ghi D1).
"""

from __future__ import annotations

import hashlib
import time
from typing import Any

from social_crawler.core.logger import get_logger
from social_crawler.db import accounts as db_accounts
from social_crawler.runtime import session_owner

logger = get_logger(__name__)

SYNC_INTERVAL_SECONDS = 600
USER_AGENT_PART = "useragent"
_STATE_KEY = "facebook:cookie_db_sync:{account}"
# Thời gian tối đa cho lần đồng bộ cuối khi nhả lease (đọc D1 + ghi D1), để thoát tiến trình không bị treo.
FINAL_SYNC_TIMEOUT_SECONDS = 5.0


def build_header(stored: str, cookies: dict[str, str]) -> str | None:
    """Chuỗi cookie mới: giữ thứ tự và `useragent` của bản đang lưu, cập nhật giá trị theo `cookies`, thêm cookie mới, bỏ
    cookie đã bị Facebook xoá. None khi phiên không còn là phiên đăng nhập hợp lệ (không bao giờ ghi phiên hỏng đè lên DB)."""
    c_user, xs = cookies.get("c_user", ""), cookies.get("xs", "")
    if not c_user.isdigit() or not xs or xs == "deleted":
        return None
    parts: dict[str, str] = {}
    for part in stored.split(";"):
        name, sep, value = part.strip().partition("=")
        if sep and name:
            parts[name.strip()] = value.strip()
    for name, value in cookies.items():
        if value in (None, "", "deleted"):
            parts.pop(name, None)
        elif name != USER_AGENT_PART:
            parts[name] = str(value)
    return "; ".join(f"{name}={value}" for name, value in parts.items())


def _cookies_digest(cookies: dict[str, str]) -> str:
    """Dấu vân tay của bộ cookie hiện tại (không phụ thuộc thứ tự) để biết nhanh có gì đổi so với lần ghi trước."""
    text = "&".join(f"{name}={cookies[name]}" for name in sorted(cookies))
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _read_state_cookies(cache: Any, account: str) -> tuple[dict[str, Any] | None, dict[str, str]]:
    """(storage_state, cookie facebook.com hiện có) lưu trong Redis của tài khoản; (None, {}) khi chưa có phiên."""
    from social_crawler.constants.facebook import STATE_REDIS_KEY_TMPL

    state = cache.get(STATE_REDIS_KEY_TMPL.format(account=account))
    if not isinstance(state, dict):
        return None, {}
    cookies: dict[str, str] = {}
    for item in state.get("cookies", []):
        if "facebook.com" in str(item.get("domain", "")) and item.get("value") != "deleted":
            cookies[str(item.get("name"))] = str(item.get("value"))
    return state, cookies


def sync(cache: Any, account: str, cookies: dict[str, str], *, now: float | None = None, force: bool = False) -> bool:
    """Ghi cookie hiện tại của `account` về DB nếu đổi và đã quá SYNC_INTERVAL_SECONDS kể từ lần ghi trước (`force=True` bỏ qua
    hạn này, dùng khi kết thúc job để cookie xoay trong khoảng chờ không bị mất). Không ghi khi phiên Redis cũ hơn cookie người
    vận hành vừa đưa vào DB (stale_state_reason) hoặc khi phiên thuộc máy khác. Không bao giờ ném lỗi: cào quan trọng hơn đồng
    bộ. True khi thật sự đã ghi."""
    from social_crawler.spiders.facebook.auth.cookies import stale_state_reason

    now = time.time() if now is None else now
    try:
        key = _STATE_KEY.format(account=account)
        last = cache.get(key) or {}
        row_pk = db_accounts.get_account_pk("facebook", account)
        row = db_accounts.get_account_by_key("facebook", account)
        if row_pk is None or row is None or str(row.get("id")) != cookies.get("c_user"):
            return False
        state, _state_cookies = _read_state_cookies(cache, account)
        if stale_state_reason(state, row) is not None:
            # DB có cookie mới hơn phiên Redis (hoặc phiên cũ không có mốc): ensure_session_current sẽ nạp lại từ DB, không ghi đè.
            return False
        header = build_header(row.get("cookie") or "", cookies)
        if header is None:
            return False
        digest = hashlib.sha256(header.encode()).hexdigest()[:16]
        if digest == last.get("digest") or header == (row.get("cookie") or ""):
            return False
        if not force and now - float(last.get("at", 0)) < SYNC_INTERVAL_SECONDS:
            return False
        if not db_accounts.update_account_cookie("facebook", row_pk, header, session_owner.current_host()):
            return False
        cache.set(key, {"digest": digest, "at": now, "cookies_digest": _cookies_digest(cookies)}, 7 * 86400)
        logger.info("facebook_cookie_db_synced", account=account, cookie_names=sorted(cookies))
        return True
    except Exception as exc:  # noqa: BLE001 - đồng bộ DB không được làm hỏng lượt cào
        logger.warning("facebook_cookie_db_sync_failed", account=account, error_type=type(exc).__name__)
        return False


def sync_final(cache: Any, account: str) -> bool:
    """Đồng bộ cuối khi nhả lease tài khoản: đọc cookie mới nhất trong storage_state ở Redis rồi ghi về DB bất kể hạn
    SYNC_INTERVAL_SECONDS (vẫn qua mọi chốt của sync). Thoát sớm, không đọc D1, khi bộ cookie y hệt lần đã ghi trước. Không bao
    giờ ném lỗi."""
    try:
        _state, cookies = _read_state_cookies(cache, account)
        if not cookies:
            return False
        last = cache.get(_STATE_KEY.format(account=account)) or {}
        if last.get("cookies_digest") == _cookies_digest(cookies):
            return False
        return sync(cache, account, cookies, force=True)
    except Exception as exc:  # noqa: BLE001 - đồng bộ DB không được làm hỏng việc nhả lease
        logger.warning("facebook_cookie_db_sync_failed", account=account, error_type=type(exc).__name__)
        return False
