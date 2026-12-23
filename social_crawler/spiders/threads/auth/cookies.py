"""
Import một phiên threads.com từ cookie lấy được ngoài Playwright (một trình duyệt đã đăng
nhập, không tự động) thẳng vào Redis - giống social_crawler.spiders.facebook.auth.cookies,
nhưng threads.com cần domain cookie và bộ cookie bắt buộc riêng: một phiên
Instagram/threads đã đăng nhập mang ds_user_id/sessionid, không phải c_user/xs của
Facebook (đã xác nhận với header Cookie của một request thật bắt được).
parse_cookie_header/extract_user_agent hoàn toàn chung (không giả định gì riêng của
Facebook), nên được dùng lại nguyên từ đó thay vì lặp lại ở đây.
"""

from __future__ import annotations

from social_crawler.clients.redis import RedisCache
from social_crawler.constants.threads import DEFAULT_ACCOUNT_KEY, REQUIRED_LOGIN_COOKIES, STATE_REDIS_KEY_TMPL
from social_crawler.core.logger import get_logger
from social_crawler.spiders.common.session_state import (
    build_storage_state_from_cookies as build_storage_state_from_cookies_for,
)
from social_crawler.spiders.common.session_state import parse_cookie_header
from social_crawler.spiders.facebook.auth.cookies import extract_user_agent
from social_crawler.spiders.threads.auth.accounts import account_key as normalize_account_key

logger = get_logger(__name__)

_HTTP_ONLY_COOKIES = frozenset({"sessionid", "ds_user_id"})

__all__ = [
    "REQUIRED_LOGIN_COOKIES",
    "build_storage_state_from_cookies",
    "extract_user_agent",
    "import_cookies",
    "parse_cookie_header",
]


def build_storage_state_from_cookies(cookies: dict[str, str] | list[dict] | str) -> dict:
    """Dựng storage_state Playwright cho domain .threads.com (logic chung ở spiders/common/session_state)."""
    return build_storage_state_from_cookies_for(
        cookies,
        domain=".threads.com",
        http_only=_HTTP_ONLY_COOKIES,
        same_site="Lax",
        skip_names=frozenset({"useragent"}),
    )


def import_cookies(cookies: dict[str, str] | list[dict] | str, account: str | None = None) -> None:
    """Bỏ qua hẳn luồng đăng nhập tương tác - xem facebook.auth.cookies.import_cookies để biết
    đầy đủ lý do. Cách dùng:

        python -m social_crawler.spiders.threads.auth.bootstrap \\
            --cookies-file my_cookies.json --account "you@example.com"
    """
    storage_state = build_storage_state_from_cookies(cookies)
    cookie_names = {c["name"] for c in storage_state["cookies"]}

    missing = [name for name in REQUIRED_LOGIN_COOKIES if name not in cookie_names]
    if missing:
        raise RuntimeError(
            f"Missing required cookie(s) {missing} - a valid logged-in session needs at least "
            f"{REQUIRED_LOGIN_COOKIES}. Got: {sorted(cookie_names)}"
        )

    key = normalize_account_key(account) if account else DEFAULT_ACCOUNT_KEY
    RedisCache().set(STATE_REDIS_KEY_TMPL.format(account=key), storage_state)
    logger.info("imported_cookies", account=key, cookie_count=len(cookie_names), names=sorted(cookie_names))
