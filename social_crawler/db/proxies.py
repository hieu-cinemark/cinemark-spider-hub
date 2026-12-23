"""platform_proxies: chọn proxy và sổ sách sức khoẻ/cooldown. Proxy chia theo nền tảng (cột platform), job có tài khoản luân
phiên trong danh sách của nền tảng (runtime/proxy_lease.py). Không còn ghim tài khoản<->proxy (assigned_proxy_id) từ 13/11/2026;
từ 18/11/2026 proxy tự đổi IP mỗi 60 giây."""

from __future__ import annotations

from typing import Any, TypedDict

from social_crawler.core.logger import get_logger
from social_crawler.db import d1
from social_crawler.db.d1 import D1Error

logger = get_logger(__name__)

_PROXY_FIELDS = "id, platform, proxy_url, username, password, login_use_proxy, ip_type, provider_key, provider_ref"
_SQL_NOW_PLUS = "strftime('%Y-%m-%dT%H:%M:%f000+00:00', 'now', '+' || {minutes} || ' minutes')"
_COOLDOWN_MAX_EXPONENT = 20


class ProxyRow(TypedDict):
    """Bản ghi cấu hình và trạng thái của một proxy."""

    id: int
    url: str
    username: str
    password: str
    login_use_proxy: bool
    # Nền tảng của dòng proxy: proxy gán cho nền tảng nào thì chỉ nền tảng đó dùng.
    platform: str
    # Gói nhà cung cấp sở hữu dòng proxy này (proxy_providers.key), None = proxy nhập
    # tay/tĩnh. Trước khi có cột này, code đoán nguồn bằng cách so proxy_url với
    # host:port trong token của từng gói.
    provider_key: str | None
    # Mã riêng của cổng này trong hệ thống nhà cung cấp (vd proxy_id của webtui, key của
    # cổng ở zingproxy). Được điền vào placeholder {ref} của link reset.
    provider_ref: str | None


def list_proxies(platform: str) -> list[ProxyRow]:
    """Mọi dòng proxy đang bật của nền tảng, bất kể
    trạng thái cooldown - khác với claim_proxy, vốn cố ý giấu dòng đang cooldown
    vì chúng đang chọn một proxy để dùng ngay. Dành cho lượt ping sức khoẻ định kỳ (xem
    proxy_health_check.py) muốn thử mọi proxy đã cấu hình, kể cả proxy đang cooldown, để
    một lần hồi phục thật xoá cooldown ngay qua record_proxy_outcome(success=True) thay vì
    chờ hết hẹn giờ mà không có bằng chứng nó đã sống lại.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    try:
        rows = d1.query(
            "SELECT id, platform, proxy_url, username, password, login_use_proxy, provider_key, provider_ref "
            "FROM platform_proxies WHERE enabled = 1 AND platform = ? ORDER BY id ASC",
            [platform],
        )
    except D1Error as exc:
        logger.error("db_list_proxies_failed", platform=platform, error=exc)
        return []
    return [proxy_row({**row, "login_use_proxy": bool(row.get("login_use_proxy"))}) for row in rows]


def claim_proxy(platform: str) -> ProxyRow | None:
    """Chọn nguyên tử proxy dùng được LRU của nền tảng và ghi last_used_at trong cùng một transaction. Cùng lý do SKIP LOCKED
    như claim_account - phương án dự phòng acquire_proxy() không ghim trước đây SELECT rồi
    UPDATE trên hai connection, nên hai chỗ gọi có thể cùng lấy một proxy.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    try:
        rows = d1.query(
            "UPDATE platform_proxies SET last_used_at = ? WHERE id = ("
            "SELECT id FROM platform_proxies WHERE enabled = 1 AND platform = ? "
            "AND (cooldown_until IS NULL OR cooldown_until <= ?) ORDER BY last_used_at ASC LIMIT 1) "
            f"RETURNING {_PROXY_FIELDS}",
            [d1.iso(), platform, d1.iso()],
        )
    except D1Error as exc:
        logger.error("db_claim_proxy_failed", platform=platform, error=exc)
        return None
    return proxy_row({**rows[0], "login_use_proxy": bool(rows[0].get("login_use_proxy"))}) if rows else None


def list_proxies_without_meta_accounts() -> list[ProxyRow]:
    """Proxy đang bật, ngoài cooldown, KHÔNG phải đường ra của tài khoản Facebook/Threads - cho việc gọi Facebook không đăng
    nhập: Meta nối tài khoản theo IP, IP bị chặn thì vạ lây tài khoản trên nó. Proxy của tài khoản Meta là mọi dòng có
    platform facebook/threads (luân phiên, không ghim); dòng khác trỏ cùng cổng với một dòng như vậy cũng bị loại."""
    try:
        rows = d1.query(
            "SELECT pp.id, pp.platform, pp.proxy_url, pp.username, pp.password, pp.login_use_proxy, pp.provider_key "
            "FROM platform_proxies pp WHERE pp.enabled = 1 AND pp.platform NOT IN ('facebook', 'threads') "
            "AND (pp.cooldown_until IS NULL OR pp.cooldown_until <= ?) "
            "AND NOT EXISTS (SELECT 1 FROM platform_proxies meta WHERE meta.platform IN ('facebook', 'threads') "
            "AND meta.proxy_url = pp.proxy_url) ORDER BY pp.id",
            [d1.iso()],
        )
    except D1Error as exc:
        logger.error("db_list_proxies_without_meta_accounts_failed", error=exc)
        return []
    return [proxy_row({**row, "login_use_proxy": bool(row.get("login_use_proxy"))}) for row in rows]


def list_public_page_proxies() -> list[ProxyRow]:
    """Proxy nền tảng "public" đang bật, không cooldown - đọc page Facebook / kênh Threads không tài khoản (13/11/2026: không
    còn ghim tài khoản nên không còn lọc theo tài khoản)."""
    try:
        rows = d1.query(
            "SELECT id, platform, proxy_url, username, password, login_use_proxy, provider_key, ip_type "
            "FROM platform_proxies WHERE enabled = 1 AND platform = 'public' "
            "AND (cooldown_until IS NULL OR cooldown_until <= ?) ORDER BY id",
            [d1.iso()],
        )
    except D1Error as exc:
        logger.error("db_list_public_page_proxies_failed", error=exc)
        return []
    return [proxy_row({**row, "login_use_proxy": bool(row.get("login_use_proxy"))}) for row in rows]


def provider_key_for_proxy_url(proxy_url: str) -> str | None:
    """Nguồn nào sở hữu cổng này (proxy_providers.key qua cột platform_proxies.provider_key),
    None nếu không có (proxy nhập tay) hoặc DB lỗi.

    Args:
        proxy_url: URL của proxy dùng cho kết nối.
    """
    try:
        rows = d1.query(
            "SELECT provider_key FROM platform_proxies WHERE proxy_url = ? AND provider_key IS NOT NULL ORDER BY id LIMIT 1",
            [proxy_url],
        )
    except D1Error as exc:
        logger.error("db_provider_key_for_proxy_url_failed", proxy_url=proxy_url, error=exc)
        return None
    return rows[0]["provider_key"] if rows else None


def proxy_row_for_url(proxy_url: str) -> ProxyRow | None:
    """Dòng proxy có địa chỉ này (dùng để đo IP đầu ra qua chính cổng khi đổi IP).

    Args:
        proxy_url: URL của proxy dùng cho kết nối.
    """
    try:
        rows = d1.query(
            f"SELECT {_PROXY_FIELDS} FROM platform_proxies WHERE proxy_url = ? ORDER BY id LIMIT 1", [proxy_url]
        )
    except D1Error as exc:
        logger.error("db_proxy_row_for_url_failed", proxy_url=proxy_url, error=exc)
        return None
    return proxy_row({**rows[0], "login_use_proxy": bool(rows[0].get("login_use_proxy"))}) if rows else None


def list_proxies_by_provider(provider_key: str) -> list[ProxyRow]:
    """Mọi dòng proxy thuộc nguồn này - cho clients/proxy_provider.py (cấp cổng kèm IP mới,
    lấy cổng cố định). Không lọc trạng thái: nguồn có cổng thì dùng được cổng đó.

    Args:
        provider_key: Khoá của `provider`.
    """
    try:
        rows = d1.query(
            f"SELECT {_PROXY_FIELDS} FROM platform_proxies WHERE provider_key = ? ORDER BY id", [provider_key]
        )
    except D1Error as exc:
        logger.error("db_list_proxies_by_provider_failed", provider_key=provider_key, error=exc)
        return []
    return [proxy_row({**row, "login_use_proxy": bool(row.get("login_use_proxy"))}) for row in rows]


def proxy_row(row: dict[str, Any]) -> ProxyRow:
    """Đọc bản ghi proxy theo định danh.

    Args:
        row: Một bản ghi nguồn.
    """
    return {
        "id": row["id"],
        "url": row["proxy_url"],
        "username": row["username"],
        "password": row["password"],
        "login_use_proxy": row["login_use_proxy"],
        "platform": row["platform"],
        "ip_type": row.get("ip_type", "unknown"),
        "provider_key": row.get("provider_key"),
        "provider_ref": row.get("provider_ref"),
    }


def platform_has_any_proxy(platform: str) -> bool:
    """Nền tảng có ít nhất một dòng platform_proxies nào hay không, bất kể sức khoẻ - cho services/pool.acquire_proxy_for_account(
    required=True) phân biệt "nền tảng này đã cấu hình proxy nhưng hiện không cái nào dùng
    được" (phải lỗi rõ ràng thay vì âm thầm chạy không proxy - xem hàm đó) với "nền tảng này
    chưa bao giờ dùng proxy" (chạy không proxy là ổn, không đổi so với trước khi có ghim cố
    định).

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    try:
        rows = d1.query("SELECT 1 AS found FROM platform_proxies WHERE platform = ? LIMIT 1", [platform])
    except D1Error as exc:
        logger.error("db_platform_has_any_proxy_failed", platform=platform, error=exc)
        return False
    return bool(rows)


# 2^20 x kể cả một base lớn (ví dụ 60 phút) vẫn nằm xa trong phạm vi interval của Postgres,
# và cao xa hơn mọi trần cooldown_max_minutes hợp lý - nên trần bên dưới luôn là thứ thực
# sự giới hạn cooldown.
_COOLDOWN_MAX_EXPONENT = 20


def _sql_proxy_failures(platform: str, proxy_url: str) -> int | None:
    """consecutive_failures hiện tại của một proxy (None = không có dòng) - để log "proxy_recovered".

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        proxy_url: URL của proxy dùng cho kết nối.
    """
    rows = d1.query(
        "SELECT consecutive_failures FROM platform_proxies WHERE platform = ? AND proxy_url = ?", [platform, proxy_url]
    )
    return int(rows[0]["consecutive_failures"]) if rows else None


def _sql_record_proxy_failure(
    platform: str, proxy_url: str, base_minutes: float, max_minutes: float
) -> dict[str, Any] | None:
    """Ghi nhận `proxy_failure`."""
    minutes = f"MIN((1 << MIN(consecutive_failures + 1, {_COOLDOWN_MAX_EXPONENT})) * ?, ?)"
    rows = d1.query(
        "UPDATE platform_proxies SET status = 'degraded', consecutive_failures = consecutive_failures + 1, "
        f"cooldown_until = {_SQL_NOW_PLUS.format(minutes=minutes)} WHERE platform = ? AND proxy_url = ? "
        "RETURNING id, consecutive_failures, cooldown_until",
        [base_minutes, max_minutes, platform, proxy_url],
    )
    return rows[0] if rows else None


def _sql_record_proxy_success(platform: str, proxy_url: str) -> None:
    """Ghi nhận `proxy_success`.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        proxy_url: URL của proxy dùng cho kết nối.
    """
    d1.query(
        "UPDATE platform_proxies SET status = 'active', consecutive_failures = 0, cooldown_until = NULL "
        "WHERE platform = ? AND proxy_url = ?",
        [platform, proxy_url],
    )


def record_proxy_outcome(platform: str, proxy_url: str, *, success: bool) -> None:
    """Cập nhật circuit-breaker sau một lần thử request/đăng nhập qua proxy này - xem
    services/pool.py. Proxy chỉ bao giờ bị xử lý kiểu lỗi nhẹ (khái niệm "checkpoint" không
    áp dụng cho proxy) - một proxy tồi vẫn là proxy, chỉ đáng lùi lại một thời gian thay vì
    tắt hẳn, vì một IP dân cư/di động đang chập chờn lúc này rất có thể hồi phục khi việc
    xoay vòng phía nhà cung cấp chuyển sang IP khác."""
    try:
        if success:
            before = _sql_proxy_failures(platform, proxy_url)
            _sql_record_proxy_success(platform, proxy_url)
            if before:
                logger.info(
                    "proxy_recovered", platform=platform, proxy_url=proxy_url, previous_consecutive_failures=before
                )
        else:
            from social_crawler.db.proxy_settings import get_setting

            row = _sql_record_proxy_failure(
                platform,
                proxy_url,
                float(get_setting("cooldown_base_minutes")),
                float(get_setting("cooldown_max_minutes")),
            )
            if row is not None:
                logger.warning(
                    "proxy_degraded",
                    platform=platform,
                    proxy_url=proxy_url,
                    consecutive_failures=row["consecutive_failures"],
                    cooldown_until=str(row["cooldown_until"]),
                )
    except d1.D1Error as exc:
        logger.error(
            "db_record_proxy_outcome_failed",
            platform=platform,
            proxy_url=proxy_url,
            success=success,
            error=exc,
        )


def lease_candidates(platform: str, pool_id: str) -> list[dict[str, Any]]:
    """Proxy dùng được của đúng pool này (cùng nền tảng); proxy ngoài pool không bao giờ được đưa ra, kể cả khi nền tảng khác rảnh.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        pool_id: Mã định danh của `pool`.
    """
    rows = d1.query(
        f"SELECT {_PROXY_FIELDS} FROM platform_proxies WHERE enabled = 1 AND platform = ? AND pool_id = ? "
        "AND (cooldown_until IS NULL OR cooldown_until <= ?) ORDER BY last_used_at ASC",
        [platform, pool_id, d1.iso()],
    )
    return [{**row, "login_use_proxy": bool(row["login_use_proxy"])} for row in rows]


def mark_proxy_used(proxy_id: int) -> None:
    """Đánh dấu `proxy_used`.

    Args:
        proxy_id: Mã định danh proxy.
    """
    d1.query("UPDATE platform_proxies SET last_used_at = ? WHERE id = ?", [d1.iso(), proxy_id])


def public_proxy_row(proxy_id: int) -> tuple[dict[str, Any] | None, bool]:
    """(dòng proxy đang bật hoặc None, có phải đường ra của tài khoản Meta không).

    Args:
        proxy_id: Mã định danh proxy.
    """
    rows = d1.query("SELECT * FROM platform_proxies WHERE id = ? AND enabled = 1", [proxy_id])
    if not rows:
        return None, False
    meta = d1.query(
        "SELECT 1 AS meta FROM platform_proxies WHERE platform IN ('facebook', 'threads') AND proxy_url = ? LIMIT 1",
        [rows[0]["proxy_url"]],
    )
    return rows[0], bool(meta)


def get_provider_row(key: str) -> dict[str, Any] | None:
    """Lấy `provider_row`.

    Returns:
        Bản ghi đã xử lý hoặc `None` khi không tạo được kết quả.
    """
    rows = d1.query("SELECT key, api_url, token FROM proxy_providers WHERE key = ?", [key])
    return rows[0] if rows else None


def record_provider_use(key: str, status: str) -> None:
    """Ghi nhận `provider_use`."""
    d1.query(
        "UPDATE proxy_providers SET last_used_at = ?, last_status = ? WHERE key = ?", [d1.iso(), status[:300], key]
    )
