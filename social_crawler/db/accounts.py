"""platform_accounts: CRUD thường ngày của pool tài khoản - lấy/nhận/cập nhật/tắt dòng, ghi
kết quả đăng nhập/phát lại và kiểm tra cookie (xem services/pool.py cho API
acquire/release phía trên)."""

from __future__ import annotations

import json
from typing import Any

from social_crawler.clients.ai import diagnose_account_failure
from social_crawler.core.logger import get_logger
from social_crawler.db import account_events, d1
from social_crawler.db.d1 import D1Error

logger = get_logger(__name__)


Account = dict[str, str]

_ACCOUNT_FIELDS = "account_id, password, totp_secret, cookie, token, email, email_password, session_host"
# TODO: bỏ fallback này khi migration cột platform_accounts.session_host (13/12/2026) đã chạy trên mọi môi trường D1 (cinemark-api tạo schema).
# Cột session_host (khoá phiên theo máy) có thể chưa được migrate: khi D1 báo thiếu cột thì bỏ nó khỏi câu SQL và coi như không có khoá
# (chạy như trước), log một lần.
_SESSION_HOST_COLUMN = "session_host"
_session_host_available = True
# strftime cho cooldown tính trong SQL: cùng độ rộng với d1.iso (SS.mmm + 000 = microsecond).
_SQL_NOW_PLUS = "strftime('%Y-%m-%dT%H:%M:%f000+00:00', 'now', '+' || {minutes} || ' minutes')"
_COOLDOWN_MAX_EXPONENT = 20
# Tài khoản không có pool thì KHÔNG được chọn để chạy (crawl / đăng nhập / nuôi / bootstrap).
_IN_POOL = "pool_id IS NOT NULL"
_KEY_MATCH = "(lower(coalesce(email, '')) = lower(?) OR lower(account_id) = lower(?))"


def _query_accounts(sql: str, params: list[Any]) -> list[dict[str, Any]]:
    """d1.query cho các câu có _ACCOUNT_FIELDS: thiếu cột session_host (chưa migrate) thì bỏ cột đó và chạy lại, log một lần.

    Args:
        sql: Câu lệnh SQL cần thực thi.
        params: Các tham số kèm theo.
    """
    global _session_host_available
    if not _session_host_available:
        return d1.query(sql.replace(", " + _SESSION_HOST_COLUMN, ""), params)
    try:
        return d1.query(sql, params)
    except D1Error as exc:
        if "no such column" not in str(exc) or _SESSION_HOST_COLUMN not in str(exc):
            raise
        _session_host_available = False
        logger.warning("db_session_host_column_missing", error=exc)
        return d1.query(sql.replace(", " + _SESSION_HOST_COLUMN, ""), params)


def nurture_only_accounts(platform: str) -> dict[str, str | None]:
    """account_id -> email của các tài khoản đang bật được đánh dấu chỉ nuôi.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    try:
        rows = d1.query(
            "SELECT account_id, email FROM platform_accounts WHERE platform = ? AND enabled = 1 AND nurture_only = 1",
            [platform],
        )
    except D1Error as exc:
        logger.error("db_nurture_only_accounts_failed", platform=platform, error=exc)
        return {}
    return {row["account_id"]: row["email"] for row in rows}


def account_dict(row: dict[str, Any]) -> Account:
    """Chuyển bản ghi tài khoản sang dictionary dùng khi chọn phiên.

    Args:
        row: Một bản ghi nguồn.
    """
    return {
        "id": row["account_id"],
        "password": row["password"],
        # Secret dạng "ABCD EFGH ...": pyotp từ chối khoảng trắng.
        "2fa": "".join(row["totp_secret"].split()) if row["totp_secret"] else row["totp_secret"],
        "cookie": row["cookie"],
        "token": row["token"],
        "email": row["email"],
        # Mật khẩu của chính email khôi phục (không phải của tài khoản nền tảng) - cần để đăng
        # nhập hộp thư đó lấy mã xác minh, chưa luồng đăng nhập nào dùng, hiện chỉ được mang theo.
        "email_password": row["email_password"],
        # Thời điểm người vận hành lưu cookie mới (cookie_db_sync không đổi cột này): dùng để biết phiên trong Redis có cũ hơn không.
        "updated_at": row.get("updated_at"),
        # Máy đang sở hữu phiên Facebook của tài khoản (runtime/session_owner.py); None/"" = chưa ai nhận (hoặc chưa migrate cột).
        "session_host": row.get("session_host"),
    }


def get_accounts(platform: str) -> list[Account]:
    """Các tài khoản đang bật của nền tảng mà pool (xem services/pool.py) hiện có thể giao ra -
    loại mọi tài khoản đang giữa cooldown (backoff của một lỗi tạm thời chưa hết) hoặc bị
    gắn 'checkpoint' (lỗi nặng - những tài khoản đó vốn cũng đã enabled=false, nhưng kiểm
    tra status rõ ràng để ghi lại lý do, thay vì chỉ dựa vào enabled). Sắp theo dùng lâu
    nhất chưa dùng lại trước (NULL - chưa dùng bao giờ - đứng đầu) để pool chỉ cần lấy
    accounts[0] thay vì cần bộ đếm xoay vòng riêng.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    try:
        rows = _query_accounts(
            f"SELECT {_ACCOUNT_FIELDS} FROM platform_accounts WHERE platform = ? AND enabled = 1 AND {_IN_POOL} "
            "AND (platform = 'facebook' OR nurture_only = 0) AND status != 'checkpoint' "
            "AND (cooldown_until IS NULL OR cooldown_until <= ?) ORDER BY last_used_at ASC, id ASC",
            [platform, d1.iso()],
        )
    except D1Error as exc:
        logger.error("db_get_accounts_failed", platform=platform, error=exc)
        return []
    return [account_dict(row) for row in rows]


def is_account_usable(platform: str, key: str, *, allow_default: bool = False) -> bool:
    """False khi dòng của tài khoản này đang bị tắt hoặc gắn 'checkpoint' - để con trỏ "tài khoản đang active" trong
    Redis không tiếp tục được dùng sau khi tài khoản đã bị tắt (2026-10-07: Threads dùng lại malanalaxx sau checkpoint
    14 lần liên tiếp vì token cache của nó vẫn còn). Slot "default" (không có dòng) chỉ
    dùng được khi allow_default=True (luồng đăng nhập tay); tài khoản không còn dòng nào (đã xoá) là False. DB lỗi cũng là False
    (đóng cửa, có log) - không để một lần đọc lỗi làm lọt tài khoản chưa kiểm tra pool.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    key = (key or "").strip().lower()
    try:
        rows = d1.query(
            "SELECT enabled, status, nurture_only, pool_id FROM platform_accounts WHERE platform = ? "
            "AND (lower(account_id) = ? OR lower(email) = ?) LIMIT 1",
            [platform, key, key],
        )
    except D1Error as exc:
        logger.error("db_is_account_usable_failed", platform=platform, account=key, error=exc)
        return False
    if not rows:
        return allow_default and key == "default"
    row = rows[0]
    if row["pool_id"] is None:
        logger.warning("account_has_no_pool", platform=platform, account=key, action="not_usable")
        return False
    return (
        bool(row["enabled"]) and row["status"] != "checkpoint" and (platform == "facebook" or not row["nurture_only"])
    )


def list_enabled_accounts(platform: str, *, include_cooldown: bool = False) -> list[Account]:
    """Các tài khoản đang bật, không bị checkpoint và KHÔNG đang cooldown của nền tảng - cho script làm ấm feed.
    Trước 24/10/2026 hàm này lấy cả tài khoản đang cooldown ("một phiên lướt nhẹ"): tài khoản vừa bật lại với 1 giờ
    nghỉ bị nuôi ngay lúc lượt 22:00 và dính checkpoint - giờ nghỉ phải là nghỉ thật. include_cooldown=True: lấy cả
    tài khoản đang cooldown (TikTok dùng làm dự phòng khi không còn tài khoản nào sẵn sàng)."""
    try:
        rows = _query_accounts(
            f"SELECT {_ACCOUNT_FIELDS} FROM platform_accounts WHERE platform = ? AND enabled = 1 AND {_IN_POOL} "
            "AND status != 'checkpoint' AND (? OR cooldown_until IS NULL OR cooldown_until <= ?) "
            "ORDER BY last_used_at ASC, id ASC",
            [platform, int(include_cooldown), d1.iso()],
        )
    except D1Error as exc:
        logger.error("db_list_enabled_accounts_failed", platform=platform, error=exc)
        return []
    return [account_dict(row) for row in rows]


def get_accounts_by_check_status(platform: str, status: str) -> list[Account]:
    """Các tài khoản đang bật của nền tảng có lần kiểm tra gần nhất (xem record_cookie_check) trả về `status`, ví dụ "dead".

    "dead" chỉ tính khi dòng không đổi gì sau lần kiểm tra đó (24/10/2026): dán cookie mới trên dashboard chỉ ghi cột
    cookie (updated_at mới) mà không xoá last_check_status, nên tài khoản đã cứu vẫn bị làn / nuôi / auto-login coi là
    chết.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        status: Trạng thái cần xử lý.
    """
    guard = (
        " AND (updated_at IS NULL OR last_checked_at IS NULL OR last_checked_at >= updated_at)"
        if status == "dead"
        else ""
    )
    try:
        rows = _query_accounts(
            f"SELECT {_ACCOUNT_FIELDS} FROM platform_accounts WHERE platform = ? AND enabled = 1 AND {_IN_POOL} AND last_check_status = ?"
            + guard
            + " ORDER BY id ASC",
            [platform, status],
        )
    except D1Error as exc:
        logger.error("db_get_accounts_by_check_status_failed", platform=platform, status=status, error=exc)
        return []
    return [account_dict(row) for row in rows]


def accounts_created_since(platform: str, since: str) -> dict[str, str | None]:
    """account_id -> email của tài khoản đang bật được thêm từ `since` (ISO) trở đi - xem services/warmup.py."""
    try:
        rows = d1.query(
            "SELECT account_id, email FROM platform_accounts WHERE platform = ? AND enabled = 1 AND created_at >= ?",
            [platform, d1.iso(since)],
        )
    except D1Error as exc:
        logger.error("db_accounts_created_since_failed", platform=platform, error=exc)
        return {}
    return {row["account_id"]: row["email"] for row in rows}


def claim_account(platform: str, exclude: set[str] | frozenset[str] = frozenset()) -> Account | None:
    """Chọn nguyên tử tài khoản khoẻ dùng lâu nhất chưa dùng lại (LRU) của nền tảng và ghi
    last_used_at trong cùng một transaction (SELECT ... FOR UPDATE SKIP LOCKED rồi UPDATE).
    Vì vậy hai lời gọi acquire_account() cùng lúc không thể cùng thấy một last_used_at cũ và
    cùng lấy đi một dòng - lời gọi thứ hai bỏ qua dòng bị khoá và lấy dòng LRU kế tiếp.

    get_accounts() vẫn là một lần đọc thường (xoay vòng Threads/TikTok vẫn liệt kê pool); chỉ
    đường lấy tài khoản kiểu Facebook mới cần nhận dòng."""
    try:
        rows = _query_accounts(
            "UPDATE platform_accounts SET last_used_at = ? WHERE id = ("
            f"SELECT id FROM platform_accounts WHERE platform = ? AND enabled = 1 AND {_IN_POOL} "
            "AND (platform = 'facebook' OR nurture_only = 0) AND status != 'checkpoint' "
            "AND (cooldown_until IS NULL OR cooldown_until <= ?) "
            "AND account_id NOT IN (SELECT value FROM json_each(?)) "
            "ORDER BY (last_check_status IS 'dead') ASC, last_used_at ASC, id ASC LIMIT 1) "
            f"RETURNING {_ACCOUNT_FIELDS}",
            [d1.iso(), platform, d1.iso(), json.dumps(sorted(exclude))],
        )
    except D1Error as exc:
        logger.error("db_claim_account_failed", platform=platform, error=exc)
        return None
    return account_dict(rows[0]) if rows else None


def count_enabled_accounts_without_pool(platform: str) -> int:
    """Số tài khoản đang bật nhưng chưa có pool - những tài khoản này không bao giờ được chọn để chạy.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    try:
        rows = d1.query(
            "SELECT count(*) AS n FROM platform_accounts WHERE platform = ? AND enabled = 1 AND pool_id IS NULL",
            [platform],
        )
    except D1Error as exc:
        logger.error("db_count_accounts_without_pool_failed", platform=platform, error=exc)
        return 0
    return int(rows[0]["n"]) if rows else 0


def get_account_pool_id(platform: str, needle: str) -> str | None:
    """pool_id của tài khoản theo khoá (email / account_id); None nếu không có pool hoặc không có dòng. Lỗi D1 lan ra."""
    needle = (needle or "").strip().lower()
    rows = d1.query(
        f"SELECT pool_id FROM platform_accounts WHERE platform = ? AND {_KEY_MATCH} ORDER BY id ASC LIMIT 1",
        [platform, needle, needle],
    )
    return rows[0]["pool_id"] if rows else None


def get_account_by_row_id(platform: str, row_id: int) -> Account | None:
    """Cùng dạng với các dòng của get_accounts(), nhưng là một dòng theo khoá chính dạng số bất
    kể enabled - dùng bởi tiktok/auth/bootstrap.py để nhắm một tài khoản cụ thể cho việc
    làm mới danh tính bằng tay, vốn vẫn phải chạy được với một tài khoản đã bị tắt sau khi
    odin_id của nó bị cũ.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        row_id: Mã định danh của bản ghi.

    Returns:
        Kết quả xử lý hoặc `None` khi không tạo được kết quả.
    """
    try:
        rows = _query_accounts(
            f"SELECT {_ACCOUNT_FIELDS} FROM platform_accounts WHERE platform = ? AND id = ?", [platform, row_id]
        )
    except D1Error as exc:
        logger.error("db_get_account_by_row_id_failed", platform=platform, row_id=row_id, error=exc)
        return None
    return account_dict(rows[0]) if rows else None


def _sql_rest_account_until(platform: str, needle: str, until: Any) -> bool:
    """Đặt mốc kết thúc thời gian nghỉ của tài khoản."""
    try:
        rows = d1.query(
            f"UPDATE platform_accounts SET cooldown_until = ? WHERE platform = ? AND {_KEY_MATCH} RETURNING id",
            [d1.iso(until), platform, needle, needle],
        )
    except D1Error as exc:
        logger.error("db_rest_account_failed", platform=platform, error=exc)
        return False
    return bool(rows)


def rest_account_until(platform: str, key: str, until: Any) -> bool:
    """Cho tài khoản (email hoặc account_id) nghỉ tới `until` (cooldown_until) - pool không giao nó ra cho tới lúc đó.
    Không đụng tới trạng thái / đếm lỗi: đây là nghỉ chủ động (vd. hết hạn mức tìm kiếm trong ngày), không phải lỗi."""
    needle = (key or "").strip()
    if not needle:
        return False
    rested = _sql_rest_account_until(platform, needle, until)
    if rested:
        account_events.record(platform, needle, "rested", until=str(until))
    return rested


def session_setup_blocked(platform: str, needle: str) -> bool:
    """True khi không được dựng lại phiên từ cookie đã lưu: tài khoản đang nghỉ, hoặc phiên đã bị từ chối ("dead") mà chưa
    có cookie mới (cùng quy ước updated_at với get_accounts_by_check_status). DB lỗi cũng là True: thà không gửi còn hơn
    phát lại đúng cookie vừa bị từ chối."""
    needle = (needle or "").strip()
    try:
        rows = d1.query(
            f"SELECT 1 AS blocked FROM platform_accounts WHERE platform = ? AND {_KEY_MATCH} "
            "AND (cooldown_until > ? OR (last_check_status = 'dead' "
            "AND (updated_at IS NULL OR last_checked_at IS NULL OR last_checked_at >= updated_at))) LIMIT 1",
            [platform, needle, needle, d1.iso()],
        )
    except D1Error as exc:
        logger.error("db_session_setup_blocked_failed", platform=platform, error=exc)
        return True
    return bool(rows)


def _sql_get_account_by_key(platform: str, needle: str) -> Account | None:
    """Lấy khoá `account_by`.

    Returns:
        Bản ghi đã xử lý hoặc `None` khi không tạo được kết quả.
    """
    try:
        rows = _query_accounts(
            # updated_at chỉ lấy ở đây (không đưa vào _ACCOUNT_FIELDS): chỉ so sánh phiên Redis với cookie DB mới cần nó.
            f"SELECT {_ACCOUNT_FIELDS}, updated_at FROM platform_accounts WHERE platform = ? AND {_KEY_MATCH} ORDER BY id ASC LIMIT 1",
            [platform, needle, needle],
        )
    except D1Error as exc:
        logger.error("db_get_account_by_key_failed", platform=platform, error=exc)
        return None
    return account_dict(rows[0]) if rows else None


def get_account_by_key(platform: str, key: str) -> Account | None:
    """Tra một dòng platform_accounts theo email hoặc account_id, kể cả dòng bị tắt/checkpoint.
    Restore trên dashboard và refresh có ghim --account cần cookie/session đã lưu kể cả khi
    pool sẽ không giao dòng đó ra cho một lượt crawl bình thường.

    Returns:
        Kết quả xử lý hoặc `None` khi không tạo được kết quả.
    """
    needle = (key or "").strip()
    return _sql_get_account_by_key(platform, needle) if needle else None


def _sql_get_account_pk(platform: str, needle: str) -> int | None:
    """Lấy `account_pk`.

    Returns:
        Số nguyên xác định được hoặc `None` khi không tạo được kết quả.
    """
    try:
        rows = d1.query(
            f"SELECT id FROM platform_accounts WHERE platform = ? AND {_KEY_MATCH} ORDER BY id ASC LIMIT 1",
            [platform, needle, needle],
        )
    except D1Error as exc:
        logger.error("db_get_account_pk_failed", platform=platform, error=exc)
        return None
    return int(rows[0]["id"]) if rows else None


def get_account_pk(platform: str, key: str) -> int | None:
    """platform_accounts.id dạng số cho email hoặc account_id, kể cả dòng bị tắt/checkpoint.
    Import cookie / restore của TikTok ghim một dòng theo cách này vì các lần ghi danh tính
    (update_tiktok_identity) dùng khoá chính, không dùng cột account_id (bị bootstrap ghi đè
    bằng device_id).

    Returns:
        Số nguyên xác định được hoặc `None` khi không tạo được kết quả.
    """
    needle = (key or "").strip()
    return _sql_get_account_pk(platform, needle) if needle else None


def session_host_available() -> bool:
    """False khi cột platform_accounts.session_host chưa có trên D1 (chưa áp migration): không có khoá phiên theo máy."""
    return _session_host_available


def get_session_host(platform: str, needle: str) -> str | None:
    """Máy đang sở hữu phiên của tài khoản (email hoặc account_id); None = chưa ai nhận. D1 lỗi thì raise D1Error."""
    needle = (needle or "").strip()
    global _session_host_available
    if not _session_host_available:
        return None
    try:
        rows = d1.query(
            f"SELECT session_host FROM platform_accounts WHERE platform = ? AND {_KEY_MATCH} ORDER BY id ASC LIMIT 1",
            [platform, needle, needle],
        )
    except D1Error as exc:
        if "no such column" in str(exc) and _SESSION_HOST_COLUMN in str(exc):
            _session_host_available = False
            logger.warning("db_session_host_column_missing", error=exc)
            return None
        raise
    if not rows:
        return None
    value = rows[0].get("session_host")
    if value is None:
        return None
    return str(value).strip() or None


def claim_session_host(platform: str, needle: str, host: str) -> bool:
    """Nhận phiên cho `host` nếu chưa ai giữ (nguyên tử). D1 lỗi thì raise D1Error."""
    needle = (needle or "").strip()
    global _session_host_available
    if not _session_host_available:
        return False
    try:
        rows = d1.query(
            "UPDATE platform_accounts SET session_host = ? WHERE platform = ? AND "
            f"{_KEY_MATCH} AND (session_host IS NULL OR session_host = '') RETURNING id",
            [host, platform, needle, needle],
        )
    except D1Error as exc:
        if "no such column" in str(exc) and _SESSION_HOST_COLUMN in str(exc):
            _session_host_available = False
            logger.warning("db_session_host_column_missing", error=exc)
            return False
        raise
    return bool(rows)


def set_session_host(platform: str, needle: str, host: str | None) -> bool:
    """Đặt/xoá chủ sở hữu phiên bất kể đang là ai (chuyển phiên). D1 lỗi thì raise D1Error."""
    needle = (needle or "").strip()
    rows = d1.query(
        f"UPDATE platform_accounts SET session_host = ? WHERE platform = ? AND {_KEY_MATCH} RETURNING id",
        [host, platform, needle, needle],
    )
    return bool(rows)


def _sql_update_account_cookie(platform: str, row_id: int, cookie: str, owner_host: str | None = None) -> bool:
    """Cập nhật `account_cookie`.

    Có `owner_host` (chỉ Facebook dùng): chỉ ghi khi phiên thuộc máy này hoặc chưa ai nhận, để máy không phải chủ không ghi cookie
    cũ đè lên cookie mới của máy chủ. Không khớp dòng nào thì log cảnh báo, không thử lại. Cột session_host chưa migrate thì bỏ
    điều kiện chủ."""
    global _session_host_available
    sql = "UPDATE platform_accounts SET cookie = ? WHERE platform = ? AND id = ?"
    params: list[Any] = [cookie, platform, row_id]
    if owner_host and _session_host_available:
        sql += " AND (session_host = ? OR session_host IS NULL OR session_host = '')"
        params.append(owner_host)
    try:
        rows = d1.query(sql + " RETURNING id", params)
    except D1Error as exc:
        if owner_host and "no such column" in str(exc) and _SESSION_HOST_COLUMN in str(exc):
            _session_host_available = False
            logger.warning("db_session_host_column_missing", error=exc)
            return update_account_cookie(platform, row_id, cookie)
        logger.error("db_update_account_cookie_failed", platform=platform, row_id=row_id, error=exc)
        return False
    if not rows and owner_host and _session_host_available:
        logger.warning("db_update_account_cookie_not_owner", platform=platform, row_id=row_id, host=owner_host)
    return bool(rows)


def update_account_cookie(platform: str, row_id: int, cookie: str, owner_host: str | None = None) -> bool:
    """Chỉ ghi đè cột cookie của một dòng - dùng khi import cookie TikTok trước khi bước bắt
    danh tính tiếp theo điền device_id/odin_id. `owner_host` (Facebook): chỉ ghi khi phiên không thuộc máy khác."""
    updated = _sql_update_account_cookie(platform, row_id, cookie, owner_host)
    if updated:
        logger.info("account_cookie_updated", platform=platform, row_id=row_id)
    else:
        logger.warning("account_cookie_update_no_match", platform=platform, row_id=row_id)
    return updated


def _sql_reactivate_account(platform: str, account_id: str) -> bool | None:
    """True/False = có/không có dòng khớp; None = lỗi D1 (đã log).

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        account_id: Mã định danh tài khoản.
    """
    try:
        rows = d1.query(
            "UPDATE platform_accounts SET enabled = 1, status = 'active', consecutive_failures = 0, cooldown_until = NULL, "
            f"last_check_note = NULL, last_checked_at = ? WHERE platform = ? AND {_KEY_MATCH} RETURNING id",
            [d1.iso(), platform, account_id, account_id],
        )
    except D1Error as exc:
        logger.error("db_reactivate_account_failed", platform=platform, account_id=account_id, error=exc)
        return None
    return bool(rows)


def reactivate_account(platform: str, account_id: str) -> None:
    """Gỡ checkpoint/tắt sau khi một lần restore (hoặc import cookie) thực sự bắt lại được
    token GraphQL với session còn sống. Khác với record_account_outcome(success=True), vốn
    không bật lại enabled - một dòng khoẻ do người tắt nên giữ tắt cho tới khi có người bật,
    nhưng một checkpoint mà cookie đã lưu vừa chứng minh là sai thì không nên giữ ở trạng
    thái kết thúc.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        account_id: Mã định danh tài khoản.
    """
    found = _sql_reactivate_account(platform, account_id)
    if found is None:
        return
    if found:
        logger.info("account_reactivated", platform=platform, account_id=account_id)
    else:
        logger.warning("account_reactivate_no_match", platform=platform, account_id=account_id)
    return


def update_tiktok_identity(
    row_id: int, *, device_id: str, odin_id: str, cookie: str, lookup_key: str | None = None
) -> bool:
    """Ghi một bộ danh tính vừa bắt được trở lại một dòng platform_accounts (platform='tiktok')
    - xem tiktok/auth/accounts.py để biết vì sao dùng lại account_id/token/cookie thay vì
    cột riêng (account_id -> device_id, token -> odin_id, cookie -> header Cookie thô). Được
    tiktok/auth/bootstrap.py gọi sau khi bắt bằng trình duyệt thành công. Không raise khi lỗi
    DB, cùng lý do như disable_account: bản thân lần bắt đã thành công, không nên lẫn lỗi ghi
    ở đây với chuyện đó.

    lookup_key: ghim do người đặt (email / pending-tiktok) để lần refresh --account tiếp
    theo vẫn tìm được dòng này sau khi account_id thành device_id.
    """
    try:
        if lookup_key:
            d1.query(
                "UPDATE platform_accounts SET account_id = ?, token = ?, cookie = ?, "
                "email = CASE WHEN coalesce(email, '') = '' THEN ? ELSE email END WHERE platform = 'tiktok' AND id = ?",
                [device_id, odin_id, cookie, lookup_key, row_id],
            )
        else:
            d1.query(
                "UPDATE platform_accounts SET account_id = ?, token = ?, cookie = ? WHERE platform = 'tiktok' AND id = ?",
                [device_id, odin_id, cookie, row_id],
            )
    except D1Error as exc:
        logger.error("db_update_tiktok_identity_failed", row_id=row_id, error=exc)
        return False
    return True


def _sql_record_account_outcome(
    platform: str, account_id: str, *, success: bool, hard_failure: bool, note: str | None
) -> dict[str, Any] | None:
    """Trả dòng {consecutive_failures, cooldown_until} của nhánh lỗi nhẹ (để chỗ gọi log), còn lại None. `note` là chẩn đoán đã tính
    sẵn cho nhánh hard_failure. Lỗi D1 được log rồi nuốt như trước."""
    try:
        if success:
            d1.query(
                "UPDATE platform_accounts SET status = 'active', consecutive_failures = 0, cooldown_until = NULL, "
                f"last_check_note = NULL, last_checked_at = ? WHERE platform = ? AND {_KEY_MATCH}",
                [d1.iso(), platform, account_id, account_id],
            )
        elif hard_failure:
            d1.query(
                "UPDATE platform_accounts SET status = 'checkpoint', enabled = 0, consecutive_failures = consecutive_failures + 1, "
                f"last_check_note = ?, last_checked_at = ? WHERE platform = ? AND {_KEY_MATCH}",
                [note, d1.iso(), platform, account_id, account_id],
            )
        else:
            minutes = f"MIN(5 * (1 << MIN(consecutive_failures + 1, {_COOLDOWN_MAX_EXPONENT})), 120)"
            rows = d1.query(
                "UPDATE platform_accounts SET consecutive_failures = consecutive_failures + 1, "
                f"cooldown_until = {_SQL_NOW_PLUS.format(minutes=minutes)} "
                f"WHERE platform = ? AND {_KEY_MATCH} RETURNING consecutive_failures, cooldown_until",
                [platform, account_id, account_id],
            )
            return rows[0] if rows else None
    except D1Error as exc:
        logger.error(
            "db_record_account_outcome_failed",
            platform=platform,
            account_id=account_id,
            success=success,
            hard_failure=hard_failure,
            error=exc,
        )
    return None


def record_account_outcome(
    platform: str, account_id: str, *, success: bool, hard_failure: bool = False, reason: str | None = None
) -> None:
    """Cập nhật circuit-breaker sau một lần thử đăng nhập/phát lại - xem services/pool.py cho
    API acquire/release mà hàm này phục vụ.

    - success: xoá mọi cooldown/chuỗi lỗi - một lần đăng nhập sạch chứng minh tài khoản lại
      ổn, bất kể trước đó đã xảy ra gì. Cũng xoá last_check_note cũ từ lần checkpoint trước -
      nó không còn mô tả trạng thái hiện tại của tài khoản.
    - hard_failure (checkpoint/2FA/không có c_user sau một lần đăng nhập thật): cùng hành
      động kết thúc mà disable_account() vốn làm cho đúng tín hiệu này - lật enabled=false để
      phải có người gỡ, không có cooldown tự hết hạn (checkpoint không tự lành theo hẹn giờ
      như bị giới hạn rate). reason, khi có, là text lỗi kỹ thuật thô (ví dụ RuntimeError mà
      bootstrap.py sắp raise) - được gửi cho AI (Bee) để có một chẩn đoán ngắn dễ đọc lưu vào
      last_check_note (xem clients/ai.diagnose_account_failure), được cinemark-api/
      dashboard hiển thị cạnh tài khoản. Cố gắng hết mức: chẩn đoán thiếu/lỗi vẫn để việc tắt
      diễn ra, chỉ để last_check_note là NULL.
    - còn lại (lỗi nhẹ - mạng chập chờn, timeout, lỗ hổng tự động hoá): backoff tăng dần
      ngắn (5 phút, 10 phút, 20 phút, ... tối đa 2 giờ) theo consecutive_failures, để một
      lượt chạy chập chờn không loại tài khoản vĩnh viễn nhưng cũng không bị thử lại ngay một
      giây sau.
    """
    note = diagnose_account_failure(reason) if (hard_failure and not success and reason) else None
    row = _sql_record_account_outcome(platform, account_id, success=success, hard_failure=hard_failure, note=note)
    if hard_failure and not success:
        logger.error(
            "account_checkpointed",
            platform=platform,
            account_id=account_id,
            note=note or "account disabled - needs manual re-login/cookie-import before it's usable again",
        )
    elif row is not None:
        logger.warning(
            "account_soft_failure",
            platform=platform,
            account_id=account_id,
            consecutive_failures=row["consecutive_failures"],
            cooldown_until=str(row["cooldown_until"]),
        )


def _sql_record_cookie_check(platform: str, account_id: str, *, status: str, note: str | None) -> bool:
    """Ghi nhận `cookie_check`."""
    try:
        d1.query(
            "UPDATE platform_accounts SET last_checked_at = ?, last_check_status = ?, last_check_note = ? "
            f"WHERE platform = ? AND {_KEY_MATCH}",
            [d1.iso(), status, note, platform, account_id, account_id],
        )
    except D1Error as exc:
        logger.error(
            "db_record_cookie_check_failed", platform=platform, account_id=account_id, status=status, error=exc
        )
        return False
    return True


def record_cookie_check(platform: str, account_id: str, *, status: str, note: str | None = None) -> None:
    """Ghi kết quả quan sát phiên từ nuôi tài khoản hoặc crawl. Chỉ đụng tới
    last_checked_at/last_check_status/last_check_note (cùng các cột kiểm tra tay mà nút
    "Check" trên dashboard của cinemark-api ghi qua update_account_check_result của nó) - cố
    ý KHÔNG dùng record_account_outcome/pool.release_account, vì docstring của chúng cảnh
    báo không gọi cho một lượt chạy "chỉ dùng lại session đã cache mà không kiểm tra mới",
    sẽ reset hoặc tăng sai một chuỗi lỗi thật mà lần kiểm tra này chưa hề chạm tới. Cố gắng
    hết mức như disable_account - một lần kiểm tra sức khoẻ không ghi được kết quả của mình
    không nên làm crash cả lô."""
    if _sql_record_cookie_check(platform, account_id, status=status, note=note) and status == "dead":
        account_events.record(platform, account_id, "session_marked_dead", note=note)


def _sql_disable_account(platform: str, account_id: str, reason: str, note: str | None) -> bool:
    """Vô hiệu hoá tài khoản trong cơ sở dữ liệu cấu hình."""
    try:
        rows = d1.query(
            "UPDATE platform_accounts SET enabled = 0, last_check_note = ?, last_checked_at = ? "
            f"WHERE platform = ? AND {_KEY_MATCH} RETURNING id",
            [note, d1.iso(), platform, account_id, account_id],
        )
    except D1Error as exc:
        logger.error("db_disable_account_failed", platform=platform, account_id=account_id, reason=reason, error=exc)
        return False
    if not rows:
        # Không có dòng nào khớp (email / account_id lạ): không được báo "đã tắt" khi chưa tắt gì.
        logger.error("db_disable_account_no_match", platform=platform, account_id=account_id, reason=reason)
        return False
    return True


def disable_account(platform: str, account_id: str, reason: str) -> bool:
    """Lật một dòng platform_accounts thành enabled=false - được gọi khi một lần đăng nhập thật
    bằng thông tin đăng nhập đã lưu của chính tài khoản trả về mà không có cookie đã đăng
    nhập, tín hiệu rõ ràng nhất cho thấy Facebook/Instagram đã bật một màn hình
    checkpoint/2FA (xem phép kiểm tra c_user/ds_user_id của
    bootstrap.py). Không raise khi lỗi DB - chỗ gọi đang xử lý dở lỗi checkpoint; một lần
    tắt không ghi được không nên che lỗi gốc đó, chỉ có nghĩa là tài khoản này được thử lại
    (và nhiều khả năng lỗi y vậy) ở vòng xoay sau thay vì bị bỏ qua. Trả về việc cập nhật có
    thực sự thành công không, để chỗ gọi biết có nên vẫn cảnh báo không. reason được gửi cho
    AI (Bee) để có một chẩn đoán ngắn dễ đọc lưu vào last_check_note (xem
    clients/ai.diagnose_account_failure) - cùng hợp đồng cố gắng hết mức như nhánh
    hard_failure của record_account_outcome: chẩn đoán thiếu/lỗi vẫn để việc tắt diễn ra,
    chỉ là không có ghi chú."""
    note = diagnose_account_failure(reason)
    if not _sql_disable_account(platform, account_id, reason, note):
        return False
    logger.error("account_disabled", platform=platform, account_id=account_id, reason=reason, note=note)
    account_events.record(platform, account_id, "account_disabled", reason=reason[:300])
    return True


def has_enabled_accounts(platform: str) -> bool:
    """Nền tảng có ít nhất một dòng platform_accounts đang bật hay không, bất kể trạng thái
    cooldown/checkpoint hiện tại - cho services/pool.acquire_account phân biệt "nền tảng này
    hoàn toàn chưa cấu hình tài khoản nào" (bình thường - quay về slot tay/mặc định) với "đã
    cấu hình tài khoản nhưng tất cả hiện đều bị checkpoint hoặc đang cooldown" (sự cố thật
    đáng cảnh báo).

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    try:
        rows = d1.query(
            f"SELECT 1 AS found FROM platform_accounts WHERE platform = ? AND enabled = 1 AND {_IN_POOL} LIMIT 1",
            [platform],
        )
    except D1Error as exc:
        logger.error("db_has_enabled_accounts_failed", platform=platform, error=exc)
        return False
    return bool(rows)
