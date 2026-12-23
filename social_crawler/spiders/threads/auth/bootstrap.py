"""
Bootstrap một phiên đăng nhập threads.com và bắt một request GraphQL thật để lấy
doc_id / fb_dtsg / lsd / __rev... rồi dùng chúng để phát lại request qua HTTP thường
(curl_cffi). Giống social_crawler.spiders.facebook.auth.bootstrap - xem docstring của
module đó để biết đầy đủ lý do (dùng lại storage_state, xoay tài khoản/import cookie, vì
sao bắt cache token thay vì tự dựng, và cùng cách phân nhánh _BootstrapType cho search và
comments).

Chạy một lần (hoặc định kỳ khi cache hết hạn):

    python -m social_crawler.spiders.threads.auth.bootstrap --query "test"

Lần chạy đầu chưa có storage_state: nếu bảng platform_accounts (xem accounts.py,
db/accounts.py) có một dòng threads đang bật, nó import thẳng trường "cookie" của tài
khoản được xoay tới (hoàn toàn không đăng nhập bằng trình duyệt). Không có cookie thì dừng và báo cần nạp cookie từ trình
duyệt thật; --manual để người vận hành tự đăng nhập. Các lần chạy sau dùng lại storage_state đã lưu và chạy headless.
"""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import parse_qsl

from patchright.sync_api import Playwright, sync_playwright

from social_crawler.clients.redis import RedisCache
from social_crawler.constants.threads import (
    ACTIVE_ACCOUNT_REDIS_KEY,
    CACHE_MAX_AGE_SECONDS,
    CACHE_REDIS_KEY_TMPL,
    COMMENTS_REDIS_KEY_TMPL,
    DEFAULT_ACCOUNT_KEY,
    STATE_REDIS_KEY_TMPL,
    STATIC_BODY_FIELDS,
    STATIC_HEADER_FIELDS,
)
from social_crawler.core.logger import bind_run_id, get_logger
from social_crawler.db.accounts import get_account_by_key, reactivate_account
from social_crawler.runtime import account_lease, pool
from social_crawler.spiders.common.session_state import AuthContextSpec, get_authenticated_context, parse_cookie_header
from social_crawler.spiders.facebook.auth.browser_interaction import BASE_DIR, launch_chromium, new_context
from social_crawler.spiders.facebook.auth.request_capture import name_requests
from social_crawler.spiders.threads.auth.accounts import account_key as normalize_account_key
from social_crawler.spiders.threads.auth.accounts import next_account
from social_crawler.spiders.threads.auth.cookies import (
    REQUIRED_LOGIN_COOKIES,
    build_storage_state_from_cookies,
    extract_user_agent,
    import_cookies,
)
from social_crawler.spiders.threads.auth.request_capture import (
    capture_graphql_requests,
    pick_comments_request,
    pick_initial_request,
    pick_paginated_comments_request,
    pick_paginated_request,
)
from social_crawler.spiders.threads.auth.triggers import comments_trigger, search_trigger

logger = get_logger(__name__)


class _BootstrapType(NamedTuple):
    """Mọi thứ khác nhau giữa một lần bootstrap "search" và "comments" - giống _BootstrapType
    của facebook.auth.bootstrap, xem docstring của module đó để biết vì sao có cái này (một
    cặp if/elif type=="search"/"comments" duy nhất lặp ba lần từng âm thầm không làm gì khi
    thêm loại mới vào một chỗ mà quên chỗ khác)."""

    trigger: Callable[[str], Callable]
    pick_initial: Callable[[list], Any]
    pick_paginated: Callable[[list], Any | None]
    cache_key_tmpl: str
    saved_log_event: str


_BOOTSTRAP_TYPES = {
    "search": _BootstrapType(
        trigger=search_trigger,
        pick_initial=pick_initial_request,
        pick_paginated=pick_paginated_request,
        cache_key_tmpl=CACHE_REDIS_KEY_TMPL,
        saved_log_event="saved_token_cache",
    ),
    "comments": _BootstrapType(
        trigger=comments_trigger,
        pick_initial=pick_comments_request,
        pick_paginated=pick_paginated_comments_request,
        # COMMENTS_REDIS_KEY_TMPL, KHÔNG phải CACHE_REDIS_KEY_TMPL: key đó giữ công thức search mà
        # threads_search phát lại. Ngày 2026-10-05 một lần bootstrap --post-url ghi đè nó bằng một
        # query feed đăng xuất, và mọi lượt search sau đó âm thầm trả về feed chung thay vì kết quả
        # theo từ khoá. Spider comment không cần công thức này (nó chỉ dùng cookie của session search
        # để GET text_feed), nên consumer giờ bootstrap Threads bằng --query - xem
        # crawl_request_consumer.ensure_threads_session.
        cache_key_tmpl=COMMENTS_REDIS_KEY_TMPL,
        saved_log_event="saved_comments_query_cache",
    ),
}


def _get_authenticated_context(
    pw: Playwright,
    redis_cache: RedisCache,
    headless: bool | None,
    force_manual: bool = False,
    prefer_account: str | None = None,
):
    """Dựng trình duyệt đã đăng nhập cho Threads (logic chung ở spiders/common/session_state.get_authenticated_context). Tên hàm /
    module được tra lúc gọi để test thay được chúng ở module này."""
    spec = AuthContextSpec(
        platform="threads",
        default_account_key=DEFAULT_ACCOUNT_KEY,
        state_key_tmpl=STATE_REDIS_KEY_TMPL,
        active_account_key=ACTIVE_ACCOUNT_REDIS_KEY,
        required_cookies=REQUIRED_LOGIN_COOKIES,
        login_url="https://www.threads.com/login/",
        login_cookie="ds_user_id",
        base_dir=BASE_DIR,
        account_key_of=lambda account: normalize_account_key(account["id"]),
        next_account=lambda cache: next_account(cache),
        get_account_by_key=get_account_by_key,
        account_lease=account_lease,
        launch_chromium=launch_chromium,
        new_context=new_context,
        parse_cookie_header=parse_cookie_header,
        extract_user_agent=extract_user_agent,
        build_storage_state=build_storage_state_from_cookies,
        save_login_state=lambda cache, account_key, context: cache.set(
            STATE_REDIS_KEY_TMPL.format(account=account_key), context.storage_state()
        ),
    )
    return get_authenticated_context(spec, pw, redis_cache, headless, force_manual, prefer_account)


def bootstrap(
    query: str,
    headless: bool | None = None,
    type: str = "search",
    force_manual: bool = False,
    prefer_account: str | None = None,
) -> None:
    """Giống `facebook/auth/bootstrap.bootstrap` nhưng cho threads.com: mở trình duyệt đăng nhập, chạy luồng kích hoạt
    của loại `type` để Threads bắn request GraphQL thật, bắt `doc_id` / `fb_dtsg` / `lsd`... và lưu vào Redis cho
    `ThreadsGraphQLClient` phát lại bằng HTTP. Hết proxy thì dừng spider bằng mã thoát riêng."""
    bootstrap_type = _BOOTSTRAP_TYPES.get(type)
    if bootstrap_type is None:
        raise ValueError(f"Unknown bootstrap type: {type}")

    redis_cache = RedisCache()

    with sync_playwright() as pw:
        try:
            browser, context, page, account_key = _get_authenticated_context(
                pw, redis_cache, headless, force_manual, prefer_account=prefer_account
            )
        except pool.ProxyPoolExhaustedError as exc:
            # Cổng bận / tài khoản bận / chưa xác nhận được đường mạng: mã 75 để consumer xếp lại, không phạt tài khoản.
            pool.abort_spider_for_network_error(exc)

        try:
            requests_seen = capture_graphql_requests(page, bootstrap_type.trigger(query))

            named = name_requests(requests_seen)
            logger.info("captured_graphql_requests", names=[name for _, name in named], count=len(named))

            initial_request = bootstrap_type.pick_initial(named)
            paginated_request = bootstrap_type.pick_paginated(named)

            if paginated_request is None:
                logger.warning(
                    "no_paginated_request_captured",
                    note="pagination will be unavailable until a future bootstrap run captures one",
                )

            headers = {k.lower(): v for k, v in initial_request.headers.items()}
            cookies = {c["name"]: c["value"] for c in context.cookies()}

            if not cookies.get("ds_user_id"):
                raise RuntimeError("Cookie ds_user_id is missing - the session does not appear to be logged in.")

            initial_body = dict(parse_qsl(initial_request.post_data or "", keep_blank_values=True))
            cache = {
                "captured_at": int(time.time()),
                "cookies": cookies,
                "headers": {k: headers[k] for k in STATIC_HEADER_FIELDS if k in headers},
                "body_static": {k: initial_body[k] for k in STATIC_BODY_FIELDS if k in initial_body},
                "doc_id": initial_body.get("doc_id"),
                "fb_api_req_friendly_name": initial_body.get("fb_api_req_friendly_name"),
                "variables_template": json.loads(initial_body.get("variables", "{}")),
            }

            if paginated_request is not None:
                paginated_body = dict(parse_qsl(paginated_request.post_data or "", keep_blank_values=True))
                cache["pagination"] = {
                    "doc_id": paginated_body.get("doc_id"),
                    "fb_api_req_friendly_name": paginated_body.get("fb_api_req_friendly_name"),
                    "variables_template": json.loads(paginated_body.get("variables", "{}")),
                }

            cache_key = bootstrap_type.cache_key_tmpl.format(account=account_key)
            redis_cache.set(cache_key, cache, ttl_seconds=CACHE_MAX_AGE_SECONDS)
            logger.info(
                bootstrap_type.saved_log_event,
                telegram=True,
                key=cache_key,
                account=account_key,
                ttl_seconds=CACHE_MAX_AGE_SECONDS,
            )
            if prefer_account:
                row = get_account_by_key("threads", prefer_account)
                if row is not None:
                    reactivate_account("threads", row["id"])
                    logger.info("account_reactivated_after_restore", platform="threads", account=account_key)
        finally:
            redis_cache.set(STATE_REDIS_KEY_TMPL.format(account=account_key), context.storage_state())
            browser.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--query", help="Search keyword used to trigger a GraphQL search request")
    parser.add_argument("--post-url", help="Post URL used to trigger a GraphQL replies-list request")
    parser.add_argument(
        "--cookies-file",
        help="Path to a JSON file with cookies from an already-logged-in browser session "
        '(either {"ds_user_id": "...", "sessionid": "...", ...} or a full Playwright cookie list). '
        "Skips manual login entirely - run this once, then run --query normally.",
    )
    parser.add_argument(
        "--account",
        help="platform_accounts id (or email). With --cookies-file, saves the imported session "
        "under that account. With --query/--post-url, reuses that account's cached storage_state "
        "or cookie field instead of rotating the pool.",
    )
    parser.add_argument(
        "--show-browser", action="store_true", help="Show the browser window even if a session already exists"
    )
    parser.add_argument(
        "--manual",
        action="store_true",
        help="Log in by hand even if platform_accounts has credentials for the rotated account - use this "
        "once when that account hits a checkpoint/verification screen auto-login can't click through.",
    )
    parser.add_argument(
        "--run-id",
        help="Set by crawl_request_consumer.py for a dashboard-triggered refresh - binds this value onto "
        "every log line this process emits (see logger.bind_run_id) so cinemark-api's refresh_tracker can "
        "isolate this exact run's own lines out of the shared consumer.log. Not needed for manual/local use.",
    )
    args = parser.parse_args()

    if args.run_id:
        bind_run_id(args.run_id)

    if args.cookies_file:
        from social_crawler.spiders.common.session_state import load_exported_cookies

        import_cookies(
            load_exported_cookies(Path(args.cookies_file).read_text(encoding="utf-8")),
            account=args.account,
        )
    elif args.post_url:
        bootstrap(
            args.post_url,
            headless=False if args.show_browser else None,
            type="comments",
            force_manual=args.manual,
            prefer_account=args.account,
        )
    else:
        bootstrap(
            args.query or "test",
            headless=False if args.show_browser else None,
            force_manual=args.manual,
            prefer_account=args.account,
        )
