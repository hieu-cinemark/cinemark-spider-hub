"""Chuyển một phiên Facebook từ máy này sang máy kia (Mac <-> VPS) mà không để hai máy cùng dùng một phiên.

Mỗi máy một Redis; máy dựng phiên từ cookie DB (cũ hơn cookie đã xoay trong Redis máy kia) sẽ bị Facebook chuyển tới
/hacked-protection/. Quy tắc: một phiên chỉ do một máy dùng. Script này chép phiên (kèm TTL) sang Redis đích, ghi cookie mới
nhất về DB một lần, đặt chủ sở hữu = máy đích (cột platform_accounts.session_host trên D1 dùng chung, xem runtime/session_owner.py)
rồi xoá phiên ở máy nguồn.

    # Trên Mac, Redis của VPS mở qua tunnel 127.0.0.1:16379
    .venv/bin/python -m scripts.handoff_session 63 --to-host vps --to-redis-host 127.0.0.1 --to-redis-port 16379 --dry-run
    .venv/bin/python -m scripts.handoff_session 63 --to-host vps --to-redis-host 127.0.0.1 --to-redis-port 16379
    .venv/bin/python -m scripts.handoff_session 63 --show-owner      # đọc session_host trên D1
    .venv/bin/python -m scripts.handoff_session 63 --release         # xoá session_host để máy nào dùng trước nhận lại

`<account>` là id dòng platform_accounts (như open_account_browser) hoặc email. Từ chối khi tài khoản đang bận ở nguồn hoặc đích
(khoá làn, lease, con trỏ active, con trỏ làn). `--to-host` là tên máy đích đúng như máy đó tự nhận (hostname, hoặc
FACEBOOK_SESSION_HOST nếu đã đặt - xem runtime/session_owner.py). Mật khẩu Redis đích: --to-redis-password hoặc biến môi
trường HANDOFF_TO_REDIS_PASSWORD.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any

from social_crawler.accounts import cookie_db_sync
from social_crawler.clients.redis import RedisCache
from social_crawler.constants.facebook import (
    ACTIVE_ACCOUNT_REDIS_KEY,
    CACHE_REDIS_KEY_TMPL,
    COMMENTS_REDIS_KEY_TMPL,
    REPLIES_REDIS_KEY_TMPL,
    STATE_REDIS_KEY_TMPL,
)
from social_crawler.core import env  # noqa: F401 - nạp .env
from social_crawler.db import accounts as db_accounts
from social_crawler.db.d1 import D1Error
from social_crawler.runtime import session_owner
from social_crawler.spiders.facebook.auth.identity import IDENTITY_KEY
from social_crawler.spiders.facebook.auth.sdk_fallback import DOCS_KEY

# Key phiên theo tài khoản được chép sang máy đích (giữ nguyên TTL).
SESSION_KEY_TEMPLATES = (
    STATE_REDIS_KEY_TMPL,
    IDENTITY_KEY,
    CACHE_REDIS_KEY_TMPL,
    COMMENTS_REDIS_KEY_TMPL,
    REPLIES_REDIS_KEY_TMPL,
    DOCS_KEY,
)
# Key chủ sở hữu kiểu cũ trên Redis (trước khi chuyển sang D1): chỉ dọn, không còn dùng làm nguồn sự thật.
# Key trạng thái cục bộ của máy: KHÔNG chép; xoá ở máy đích để không chặn job đầu tiên bằng lỗi cũ của máy nguồn.
CLEARED_KEY_TEMPLATES = (
    "facebook:http_refresh_failed:{account}",
    "facebook:protocol_pause:{account}",
    "facebook:empty_node:{account}",
    "facebook:cookie_db_sync:{account}",
)
LEASE_KEY_TMPL = "account_lease:facebook:{account}"
LANE_LOCK_KEY_TMPL = "facebook:lane_lock:{account}"
LANE_POINTER_PATTERN = "facebook:lane:*:*:account"


def resolve_account(raw: str) -> str:
    """Email (đã chuẩn hoá) của tài khoản Facebook từ id dòng platform_accounts hoặc email. Không thấy dòng thì raise.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
    """
    text = raw.strip()
    if not text.isdigit():
        return text.lower()
    from scripts.open_account_browser import lease_owner, load_accounts

    rows = load_accounts([int(text)])
    if not rows or rows[0]["platform"] != "facebook":
        raise SystemExit(f"Facebook account row {text} not found")
    return lease_owner(rows[0])


def busy_reasons(cache: Any, account: str) -> list[str]:
    """Các lý do tài khoản đang bận trên Redis `cache` (rỗng = rảnh): khoá làn, lease, con trỏ active, con trỏ làn.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        account: Tài khoản dùng cho thao tác.
    """
    reasons: list[str] = []
    if cache.get(LANE_LOCK_KEY_TMPL.format(account=account)) is not None:
        reasons.append("lane lock present")
    if cache.get(LEASE_KEY_TMPL.format(account=account)) is not None:
        reasons.append("account lease held")
    active = cache.get(ACTIVE_ACCOUNT_REDIS_KEY)
    if isinstance(active, str) and active.strip().lower() == account:
        reasons.append("it is the active account pointer")
    for pointer_key in cache.scan_keys(LANE_POINTER_PATTERN):
        held = cache.get(pointer_key)
        if isinstance(held, str) and held.strip().lower() == account:
            reasons.append(f"a lane holds it ({pointer_key})")
    return reasons


def cookies_from_state(raw_state: str | None) -> dict[str, str]:
    """Cookie facebook.com (tên -> giá trị) trong storage_state dạng chuỗi JSON thô."""
    if not raw_state:
        return {}
    state = json.loads(raw_state)
    cookies: dict[str, str] = {}
    for cookie in state.get("cookies", []):
        domain = str(cookie.get("domain", ""))
        if "facebook.com" not in domain:
            continue
        cookies[str(cookie.get("name"))] = str(cookie.get("value"))
    return cookies


def describe_ttl(ttl_ms: int | None) -> str:
    """Chuỗi TTL dễ đọc."""
    if ttl_ms is None:
        return "no expiry"
    return f"ttl {ttl_ms // 1000}s"


def same_redis(first: Any, second: Any) -> bool:
    """True khi hai RedisCache trỏ vào CÙNG một Redis (cùng host, port, db, prefix) - chế độ Mac và VPS dùng chung Redis qua tunnel.
    Không đọc được thông tin kết nối thì coi là khác (không chặn nhầm)."""

    def identity(cache: Any) -> tuple | None:
        try:
            kwargs = cache._client.connection_pool.connection_kwargs
            return (str(kwargs.get("host")), int(kwargs.get("port", 6379)), int(kwargs.get("db", 0)), cache._prefix)
        except AttributeError, TypeError, ValueError:
            return None

    first_id = identity(first)
    return first_id is not None and first_id == identity(second)


def make_cache(host: str, port: int, password: str | None, db: int) -> RedisCache:
    """RedisCache tới một Redis chỉ định rõ (không đọc biến môi trường REDIS_*)."""
    return RedisCache(host=host, port=port, db=db, password=password)


def show_owner(account: str) -> int:
    """In chủ sở hữu (session_host) của tài khoản trên D1 và tên máy này.

    Args:
        account: Tài khoản dùng cho thao tác.
    """
    print(f"account {account}")
    print(f"  this machine: {session_owner.current_host()}")
    if not db_accounts.session_host_available():
        print("  owner: (column session_host not migrated yet - no lock)")
        return 0
    try:
        owner = db_accounts.get_session_host("facebook", account)
    except D1Error as exc:
        print(f"ERROR: cannot read D1: {exc}")
        return 3
    if not db_accounts.session_host_available():
        print("  owner: (column session_host not migrated yet - no lock)")
        return 0
    print(f"  D1 owner: {owner or '(none)'}")
    return 0


def release_owner(account: str, source: Any, *, dry_run: bool) -> int:
    """Xoá session_host của tài khoản trên D1 để máy nào dùng trước sẽ nhận lại. Từ chối khi tài khoản đang bận ở máy này."""
    reasons = busy_reasons(source, account)
    if reasons:
        print(f"REFUSED: account is busy on source: {', '.join(reasons)}")
        return 2
    print(f"[{'DRY-RUN' if dry_run else 'RELEASE'}] clear session_host of {account}")
    if dry_run:
        print("[DRY-RUN] nothing written")
        return 0
    try:
        found = db_accounts.set_session_host("facebook", account, None)
    except D1Error as exc:
        print(f"ERROR: D1 write failed: {exc}")
        return 3
    if not found:
        print("REFUSED: account row not found in DB")
        return 2
    session_owner.forget_cached_owner(source, account)
    print("done: session_host cleared")
    return 0


def run_handoff(account: str, to_host: str, source: Any, target: Any, *, dry_run: bool) -> int:
    """Chuyển phiên `account` từ Redis `source` sang `target`. Trả mã thoát (0 = xong / dry-run thành công)."""
    if same_redis(source, target):
        # Mac và VPS dùng chung một Redis (tunnel): không có gì để chép, và bước "xoá phiên ở nguồn" sẽ xoá luôn phiên vừa chép.
        print(
            "REFUSED: source and target are the same Redis (shared tunnel mode) - copying would be a no-op and deleting the "
            "source session would delete the target's. Switch the owner only: stop the account on the old machine, then "
            "use --release (next machine to use it claims it)."
        )
        return 2
    mode = "DRY-RUN" if dry_run else "HANDOFF"
    print(f"[{mode}] account {account} -> host {to_host}")

    # 1. Từ chối khi bận ở nguồn hoặc đích.
    for label, cache in (("source", source), ("target", target)):
        reasons = busy_reasons(cache, account)
        if reasons:
            print(f"REFUSED: account is busy on {label}: {', '.join(reasons)}")
            return 2

    # 2. Đọc phiên ở nguồn.
    entries: list[tuple[str, str, int | None]] = []
    for template in SESSION_KEY_TEMPLATES:
        key = template.format(account=account)
        raw, ttl_ms = source.read_raw(key)
        if raw is None:
            print(f"  skip (missing on source): {key}")
            continue
        entries.append((key, raw, ttl_ms))
    state_key = STATE_REDIS_KEY_TMPL.format(account=account)
    state_raw = None
    for key, raw, _ttl in entries:
        if key == state_key:
            state_raw = raw
    if state_raw is None:
        print(f"REFUSED: no storage_state on source ({state_key}) - nothing to hand off")
        return 2
    cookies = cookies_from_state(state_raw)

    # 3. Chuẩn bị bản cookie cho DB (không ghi nếu phiên không hợp lệ).
    row_pk = db_accounts.get_account_pk("facebook", account)
    row = db_accounts.get_account_by_key("facebook", account)
    if row_pk is None or row is None:
        print("REFUSED: account row not found in DB")
        return 2
    if str(row.get("id")) != cookies.get("c_user"):
        print("REFUSED: storage_state c_user does not match the DB row")
        return 2
    new_header = cookie_db_sync.build_header(row.get("cookie") or "", cookies)
    if new_header is None:
        print("REFUSED: storage_state is not a valid logged-in session")
        return 2
    # Thăm dò cột session_host trước khi chép gì: chưa migrate hoặc D1 lỗi thì không chuyển được quyền sở hữu.
    try:
        current_owner = db_accounts.get_session_host("facebook", account)
    except D1Error as exc:
        print(f"REFUSED: cannot read session_host from D1: {exc}")
        return 3
    if not db_accounts.session_host_available():
        print("REFUSED: column platform_accounts.session_host is not migrated yet (apply the D1 migration first)")
        return 2
    print(f"current D1 owner: {current_owner or '(none)'}")
    db_changed = new_header != (row.get("cookie") or "")

    # 4. Báo kế hoạch.
    print("copy to target:")
    for key, _raw, ttl_ms in entries:
        print(f"  {key} ({describe_ttl(ttl_ms)})")
    cleared_keys = [template.format(account=account) for template in CLEARED_KEY_TEMPLATES]
    print("clear on target (stale markers):")
    for key in cleared_keys:
        print(f"  {key}")
    print(f"D1 cookie write: {'yes' if db_changed else 'no (already current)'}")
    print(f"set owner on D1: platform_accounts.session_host = {to_host}")
    print("delete on source after copy:")
    for key, _raw, _ttl in entries:
        print(f"  {key}")
    print(f"  {cleared_keys[-1]}")
    if dry_run:
        print("[DRY-RUN] nothing written")
        return 0

    # 5. Thực hiện: chép, xoá dấu cũ ở đích.
    for key, raw, ttl_ms in entries:
        target.write_raw(key, raw, ttl_ms)
    for key in cleared_keys:
        target.delete(key)
    # 6. Ghi cookie mới về DB một lần, bỏ qua giới hạn 10 phút của cookie_db_sync (không đổi updated_at).
    db_ok = True
    if db_changed:
        db_ok = db_accounts.update_account_cookie("facebook", row_pk, new_header)
        if not db_ok:
            print("WARNING: D1 cookie write failed; DB cookie stays stale (target still has the fresh session)")
    # 7. Chủ sở hữu = máy đích (D1 dùng chung). Ghi lỗi thì dừng, KHÔNG xoá phiên ở nguồn (chưa ai bị khoá ngoài).
    try:
        found = db_accounts.set_session_host("facebook", account, to_host)
    except D1Error as exc:
        print(f"ERROR: could not set session_host on D1 ({exc}); source session kept. Fix D1 and run again.")
        return 3
    if not found:
        print("ERROR: account row not found when setting session_host; source session kept")
        return 3
    # Dọn key chủ sở hữu kiểu cũ và bộ nhớ đệm chủ sở hữu (cả hai Redis) để lần kiểm tra sau đọc lại D1.
    for cache in (source, target):
        cache.delete(session_owner.LEGACY_OWNER_KEY_TMPL.format(account=account))
        session_owner.forget_cached_owner(cache, account)
    # Xoá phiên ở nguồn để nguồn không dùng nhầm.
    for key, _raw, _ttl in entries:
        source.delete(key)
    source.delete(cleared_keys[-1])
    print(f"done: {len(entries)} keys copied, session_host = {to_host}, source session deleted")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Điểm vào dòng lệnh.

    Args:
        argv: Danh sách đối số dòng lệnh (mặc định `None`).
    """
    parser = argparse.ArgumentParser(description="Hand off a Facebook session between machines (Mac <-> VPS).")
    parser.add_argument("account", help="platform_accounts row id or account email")
    parser.add_argument("--to-host", help="owner name of the target machine (its hostname or FACEBOOK_SESSION_HOST)")
    parser.add_argument("--to-redis-host", help="target Redis host (e.g. 127.0.0.1 via tunnel)")
    parser.add_argument("--to-redis-port", type=int, default=6379)
    parser.add_argument("--to-redis-password", default=os.getenv("HANDOFF_TO_REDIS_PASSWORD"))
    parser.add_argument("--to-redis-db", type=int, default=0)
    parser.add_argument("--dry-run", action="store_true", help="print the plan, write nothing")
    parser.add_argument("--show-owner", action="store_true", help="print the owner (session_host) stored on D1")
    parser.add_argument(
        "--release", action="store_true", help="clear session_host on D1 so the next machine to use it claims it"
    )
    args = parser.parse_args(argv)

    account = resolve_account(args.account)
    source = RedisCache()
    target = None
    if args.to_redis_host:
        target = make_cache(args.to_redis_host, args.to_redis_port, args.to_redis_password, args.to_redis_db)
    if args.show_owner:
        return show_owner(account)
    if args.release:
        return release_owner(account, source, dry_run=args.dry_run)
    if target is None or not args.to_host:
        parser.error("--to-host and --to-redis-host are required (unless --show-owner / --release)")
    return run_handoff(account, args.to_host.strip(), source, target, dry_run=args.dry_run)


if __name__ == "__main__":
    sys.exit(main())
