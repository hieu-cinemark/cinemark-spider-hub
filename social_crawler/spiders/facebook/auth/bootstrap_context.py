"""Dựng ngữ cảnh trình duyệt đã đăng nhập cho một lần bootstrap Facebook: nạp phiên đã lưu, kiểm tra phiên còn dùng được, đánh dấu phiên chết."""

from __future__ import annotations

import time

from patchright.sync_api import Playwright

from social_crawler.accounts.session_quality import assess
from social_crawler.clients.redis import RedisCache
from social_crawler.constants.facebook import (
    ACTIVE_ACCOUNT_REDIS_KEY,
    DEFAULT_ACCOUNT_KEY,
    STATE_REDIS_KEY_TMPL,
)
from social_crawler.core.logger import get_logger
from social_crawler.db import account_events
from social_crawler.db.accounts import get_account_by_key, record_cookie_check
from social_crawler.runtime import account_lease, pool
from social_crawler.spiders.common.session_state import AuthContextSpec, get_authenticated_context, parse_cookie_header
from social_crawler.spiders.facebook.auth.accounts import account_key as normalize_account_key
from social_crawler.spiders.facebook.auth.accounts import next_account
from social_crawler.spiders.facebook.auth.browser_interaction import BASE_DIR, launch_chromium
from social_crawler.spiders.facebook.auth.cookies import (
    IMPORTED_AT_KEY,
    REQUIRED_LOGIN_COOKIES,
    browser_storage_state,
    build_storage_state_from_cookies,
)
from social_crawler.spiders.facebook.auth.cookies import (
    extract_facebook_user_agent as extract_user_agent,
)
from social_crawler.spiders.facebook.auth.identity import new_facebook_context as new_context
from social_crawler.spiders.facebook.auth.identity import save_native_state

logger = get_logger(__name__)


def mark_session_dead(redis_cache: RedisCache, account_key: str, *, page_url: str) -> None:
    """Session dùng lại (storage_state hoặc cột cookie) không bắt được request GraphQL nào - gần
    như luôn là Facebook đã đăng xuất nó phía server. Trước 2026-10-05 lượt chạy chỉ raise, nên tài
    khoản vẫn là ACTIVE_ACCOUNT_REDIS_KEY và mọi job comment sau đó (vốn ghim vào tài khoản active)
    lại bootstrap đúng tài khoản chết này, cứ khoảng 45 giây một lần. Giờ:
      - xoá storage_state đã lưu và con trỏ active nếu đang trỏ vào nó,
      - ghi last_check_status='dead' (để luồng đăng nhập lại nhặt nó),
      - trả tài khoản về pool với lỗi nhẹ (cooldown) để next_account() chọn tài khoản khác.

    Args:
        redis_cache: Client dùng để đọc và ghi bộ nhớ đệm Redis.
        account_key: Khoá nhận diện tài khoản.
        page_url: Địa chỉ URL của trang.
    """
    redis_cache.delete(STATE_REDIS_KEY_TMPL.format(account=account_key))
    if redis_cache.get(ACTIVE_ACCOUNT_REDIS_KEY) == account_key:
        redis_cache.delete(ACTIVE_ACCOUNT_REDIS_KEY)
    row = get_account_by_key("facebook", account_key)
    if row is None:
        return
    if "/checkpoint" in (page_url or "").lower():
        # Trang xác minh danh tính (vd. /checkpoint/828281030927956/, 24/10/2026 aurorassas40): tắt + gắn 'checkpoint'
        # (lỗi nặng) thay vì 'dead', vì nạp lại cookie cũng không qua được.
        note = f"token refresh redirected to {page_url} (identity confirmation)"
        record_cookie_check("facebook", row["id"], status="dead", note=note)
        pool.release_account("facebook", row["id"], success=False, hard_failure=True, reason=note)
        logger.error("facebook_session_checkpointed", account=account_key, page_url=page_url, telegram=True)
        return
    note = f"reused session captured no GraphQL request (page {page_url}) - logged out server-side?"
    record_cookie_check("facebook", row["id"], status="dead", note=note)
    pool.release_account("facebook", row["id"], success=False, reason=note)
    logger.warning("facebook_session_marked_dead", account=account_key, telegram=True)


def _check_cookie_quality(account_cookies: dict[str, str], account: dict | None, account_key: str) -> None:
    """Từ chối cookie không đủ chất lượng (thiếu UA gốc, cookie lạ...) trước khi dựng phiên từ nó."""
    quality = assess(account_cookies, extract_user_agent(account_cookies), (account or {}).get("id"))
    if not quality.usable:
        account_events.record("facebook", account_key, "cookie_refused", problems=quality.problems, **quality.facts)
        raise RuntimeError(f"Account {account_key!r} cookie refused: {', '.join(quality.problems)}")


def _get_authenticated_context(
    pw: Playwright,
    redis_cache: RedisCache,
    headless: bool | None,
    force_manual: bool = False,
    prefer_account: str | None = None,
):
    """Dựng trình duyệt đã đăng nhập cho Facebook (logic chung ở spiders/common/session_state.get_authenticated_context). Tên
    hàm / module được tra lúc gọi để test thay được chúng ở module này."""
    spec = AuthContextSpec(
        platform="facebook",
        default_account_key=DEFAULT_ACCOUNT_KEY,
        state_key_tmpl=STATE_REDIS_KEY_TMPL,
        active_account_key=ACTIVE_ACCOUNT_REDIS_KEY,
        required_cookies=REQUIRED_LOGIN_COOKIES,
        login_url="https://www.facebook.com/login",
        login_cookie="c_user",
        base_dir=BASE_DIR,
        account_key_of=lambda account: normalize_account_key(account.get("email") or account["id"]),
        next_account=lambda cache: next_account(),
        get_account_by_key=get_account_by_key,
        account_lease=account_lease,
        launch_chromium=launch_chromium,
        new_context=new_context,
        parse_cookie_header=parse_cookie_header,
        extract_user_agent=extract_user_agent,
        build_storage_state=build_storage_state_from_cookies,
        save_login_state=save_native_state,
        to_browser_state=browser_storage_state,
        check_cookie_quality=_check_cookie_quality,
        stamp_imported=lambda state: {**state, IMPORTED_AT_KEY: time.time()},
        allow_direct_browser=True,
        context_needs_cache=True,
    )
    return get_authenticated_context(spec, pw, redis_cache, headless, force_manual, prefer_account)
