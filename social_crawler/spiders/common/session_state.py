"""Phần dùng chung của phiên đăng nhập (storage_state Playwright) cho Facebook, Threads và TikTok.

Trước đây ba nền tảng mỗi nơi tự chép: dựng storage_state từ cookie, đọc header Cookie, kiểm tra storage_state đọc từ Redis, bắt
request GraphQL và dựng browser context đã đăng nhập. Chỗ khác nhau giữa các nền tảng (domain cookie, cookie httpOnly, cookie bắt buộc,
cách đặt khoá tài khoản...) được truyền vào bằng tham số hoặc `AuthContextSpec`; module từng nền tảng chỉ còn lớp mỏng gọi hàm ở đây.

Đọc header Cookie dùng bản kiểm tra chặt (từng của TikTok): bỏ tên cookie rác (giá trị bị đẩy lên thành tên) và giá trị chứa ";".
"""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from patchright.sync_api import Playwright, Request, Response

from social_crawler.clients.redis import RedisCache
from social_crawler.core.logger import get_logger
from social_crawler.runtime import pool

logger = get_logger(__name__)

_COOKIE_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_MAX_COOKIE_NAME_LEN = 64
_ONE_YEAR_SECONDS = 365 * 24 * 3600

# Extension xuất cookie (EditThisCookie, Cookie-Editor - định dạng chrome.cookies) dùng tên giá trị sameSite riêng.
_SAME_SITE = {"no_restriction": "None", "none": "None", "lax": "Lax", "strict": "Strict", "unspecified": "Lax"}


def is_valid_cookie_name(name: str) -> bool:
    """Bỏ rác do Playwright/tách header (giá trị bị đẩy lên thành tên). Một lần restore từng lưu một khối MSA 400 ký tự kết thúc
    bằng `|tt_csrf_token` làm tên cookie; item_list đã đăng nhập sau đó trả 200 rỗng.

    Args:
        name: Tên cookie.

    Returns:
        `True` khi tên hợp lệ, `False` trong trường hợp còn lại.
    """
    return bool(name) and len(name) <= _MAX_COOKIE_NAME_LEN and _COOKIE_NAME_RE.fullmatch(name) is not None


def _split_cookie_header(raw: str) -> dict[str, str]:
    """Tách chuỗi `a=1; b=2` thành dict, chưa kiểm tên/giá trị."""
    cookies: dict[str, str] = {}
    for part in raw.split(";"):
        part = part.strip()
        if not part or "=" not in part:
            continue
        name, _, value = part.partition("=")
        cookies[name.strip()] = value.strip()
    return cookies


def cookie_map(cookies: dict[str, str] | list[dict] | str) -> dict[str, str]:
    """Chuẩn hoá mọi dạng cookie (header thô, JSON, dict, danh sách cookie Playwright) về {tên: giá trị} đã lọc tên/giá trị rác.

    Args:
        cookies: Cookie ở một trong các dạng trên.

    Returns:
        Ánh xạ tên cookie sang giá trị.
    """
    if isinstance(cookies, str):
        text = cookies.strip()
        if text[:1] in "[{":
            try:
                return cookie_map(json.loads(text))
            except json.JSONDecodeError:
                pass  # không phải JSON: thử đọc như header Cookie thô bên dưới
        return cookie_map(_split_cookie_header(text))
    if isinstance(cookies, list):
        items = ((str(c["name"]), str(c.get("value") or "")) for c in cookies if c.get("name"))
    else:
        items = ((str(k), str(v)) for k, v in cookies.items())
    return {name: value for name, value in items if is_valid_cookie_name(name) and ";" not in value}


def parse_cookie_header(raw: str) -> dict[str, str]:
    """Phân tích một chuỗi header `Cookie:` thô ("c_user=123; xs=abc") thành dict đã lọc rác.

    Args:
        raw: Chuỗi header Cookie.
    """
    return cookie_map(_split_cookie_header(raw or ""))


def to_cookie_header(cookies: dict[str, str] | list[dict] | str) -> str:
    """Ghép cookie về dạng header `a=1; b=2` (đã lọc rác)."""
    return "; ".join(f"{name}={value}" for name, value in cookie_map(cookies).items())


def load_exported_cookies(raw: str) -> dict[str, str] | list[dict] | str:
    """Nhận bất cứ thứ gì người dùng thực sự dán từ trình duyệt thật: JSON ({name: value} hoặc danh sách cookie Playwright)
    *hoặc* một header Cookie thô (`c_user=...; xs=...`).

    Args:
        raw: Nội dung file / chuỗi dán vào.
    """
    text = (raw or "").strip().lstrip("\ufeff")
    if not text:
        raise RuntimeError("Cookie import was empty.")
    if text.lower().startswith("cookie:"):
        text = text.split(":", 1)[1].strip()
        if not text:
            raise RuntimeError("Cookie import was empty.")
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return text
    if isinstance(parsed, str):
        inner = parsed.strip()
        if not inner:
            raise RuntimeError("Cookie import was empty.")
        try:
            return json.loads(inner)
        except json.JSONDecodeError:
            return inner
    return parsed


def normalize_cookie(cookie: dict, default_domain: str, http_only: set[str] | frozenset[str]) -> dict:
    """Một cookie kiểu Playwright hoặc kiểu extension trình duyệt -> đúng các trường Playwright nhận. Cookie xuất từ extension
    (sameSite "no_restriction", expirationDate, hostOnly, storeId...) làm new_context() lỗi "expected one of (Strict|Lax|None)".

    Args:
        cookie: Cookie gốc.
        default_domain: Domain dùng khi cookie không ghi domain.
        http_only: Tên các cookie mặc định là httpOnly.
    """
    same_site = str(cookie.get("sameSite") or "").strip()
    if cookie.get("session"):
        expires = -1
    else:
        expires = cookie.get("expires", cookie.get("expirationDate", time.time() + _ONE_YEAR_SECONDS))
    return {
        "name": str(cookie["name"]),
        "value": str(cookie.get("value") or ""),
        "domain": cookie.get("domain") or default_domain,
        "path": cookie.get("path") or "/",
        "expires": float(expires) if expires is not None else -1,
        "httpOnly": bool(cookie.get("httpOnly", cookie["name"] in http_only)),
        "secure": bool(cookie.get("secure", True)),
        "sameSite": _SAME_SITE.get(same_site.lower(), same_site if same_site in ("Strict", "Lax", "None") else "None"),
    }


def build_storage_state_from_cookies(
    cookies: dict[str, str] | list[dict] | str,
    *,
    domain: str,
    http_only: set[str] | frozenset[str],
    same_site: str,
    skip_names: frozenset[str] = frozenset(),
) -> dict:
    """Dựng dict storage_state Playwright từ cookie lấy ngoài script này (một phiên trình duyệt đã đăng nhập).

    Nhận header `Cookie:` thô, ánh xạ {name: value}, hoặc danh sách đầy đủ cookie kiểu Playwright / extension (dùng nguyên, chỉ
    chuẩn hoá trường).

    Args:
        cookies: Cookie ở một trong các dạng trên.
        domain: Domain đặt cho cookie dạng {name: value} (ví dụ ".facebook.com").
        http_only: Tên các cookie httpOnly (khớp Set-Cookie thật của nền tảng).
        same_site: Giá trị sameSite đặt cho cookie dạng {name: value}.
        skip_names: Tên (viết thường) bị bỏ, ví dụ cookie giả "useragent".
    """
    if isinstance(cookies, str):
        cookies = parse_cookie_header(cookies)

    if isinstance(cookies, dict):
        expires = time.time() + _ONE_YEAR_SECONDS
        cookie_list = [
            {
                "name": name,
                "value": value,
                "domain": domain,
                "path": "/",
                "expires": expires,
                "httpOnly": name in http_only,
                "secure": True,
                "sameSite": same_site,
            }
            for name, value in cookie_map(cookies).items()
            if name.lower() not in skip_names
        ]
    else:
        cookie_list = [normalize_cookie(c, domain, http_only) for c in cookies if isinstance(c, dict) and c.get("name")]
    return {"cookies": cookie_list, "origins": []}


def is_valid_storage_state(state: Any, required: tuple[str, ...]) -> bool:
    """Kiểm tra nhanh một storage_state nạp từ Redis trước khi đưa cho new_context(): cache hỏng/thiếu (đổi schema qua một lần
    deploy, sửa tay, ghi bị gián đoạn) nên kích hoạt đăng nhập mới thay vì một lần crash không chẩn đoán được sâu trong Playwright.

    Args:
        state: Giá trị đọc từ Redis.
        required: Tên các cookie bắt buộc của phiên đăng nhập.

    Returns:
        `True` khi có đủ cookie bắt buộc, `False` trong trường hợp còn lại.
    """
    if not isinstance(state, dict) or not isinstance(state.get("cookies"), list):
        return False
    cookie_names = {c.get("name") for c in state["cookies"] if isinstance(c, dict)}
    return all(name in cookie_names for name in required)


def capture_requests(
    page,
    trigger: Callable[[Any], Any],
    wanted: Callable[[Request], bool],
    timeout_s: float = 25.0,
    on_response: Callable[[Response], None] | None = None,
) -> list[Request]:
    """Chạy `trigger(page)` và thu mọi request thoả `wanted` bắt được trong `timeout_s` giây. Listener luôn được gỡ (try/finally)
    kể cả khi trigger lỗi, để lần gọi sau không cộng dồn listener cũ.

    Args:
        page: Trang Playwright.
        trigger: Hàm kích hoạt request (gõ tìm kiếm, cuộn...).
        wanted: Điều kiện chọn request.
        timeout_s: Thời gian chờ sau trigger.
        on_response: Handler response tuỳ chọn, gắn trong cùng khoảng thời gian.

    Returns:
        Các request bắt được, theo thứ tự.
    """
    captured: list[Request] = []

    def on_request(request: Request) -> None:
        if wanted(request):
            captured.append(request)

    page.on("request", on_request)
    if on_response is not None:
        page.on("response", on_response)
    try:
        trigger(page)
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            page.wait_for_timeout(250)
    finally:
        page.remove_listener("request", on_request)
        if on_response is not None:
            page.remove_listener("response", on_response)
    return captured


@dataclass(frozen=True)
class AuthContextSpec:
    """Mọi thứ khác nhau giữa các nền tảng trong `get_authenticated_context`. Các hàm (next_account, launch_chromium...) do module
    nền tảng truyền vào lúc gọi để test vẫn thay được chúng ở module đó."""

    platform: str
    default_account_key: str
    state_key_tmpl: str
    active_account_key: str
    required_cookies: tuple[str, ...]
    login_url: str
    # Cookie chỉ xuất hiện sau khi đăng nhập thật (c_user / ds_user_id).
    login_cookie: str
    base_dir: Any
    account_key_of: Callable[[dict], str]
    next_account: Callable[[RedisCache], dict | None]
    get_account_by_key: Callable[..., dict | None]
    account_lease: Any
    launch_chromium: Callable[..., Any]
    new_context: Callable[..., Any]
    parse_cookie_header: Callable[[str], dict[str, str]]
    extract_user_agent: Callable[[dict[str, str]], str | None]
    build_storage_state: Callable[[Any], dict]
    # Lưu storage_state sau khi người vận hành đăng nhập tay.
    save_login_state: Callable[[RedisCache, str, Any], None]
    # Đổi storage_state lưu ở Redis sang dạng Playwright nhận (Facebook bỏ khoá riêng của spider-hub).
    to_browser_state: Callable[[Any], Any] = lambda state: state
    # Kiểm chất lượng cookie trước khi dùng (Facebook); raise RuntimeError để từ chối.
    check_cookie_quality: Callable[[dict[str, str], dict | None, str], None] | None = None
    # Đóng dấu giờ nạp cookie vào state vừa dựng từ cột cookie (Facebook dùng để không bị nạp đè bằng cookie cũ hơn).
    stamp_imported: Callable[[dict], dict] | None = None
    # Cho phép FACEBOOK_BROWSER_DIRECT: trình duyệt đi thẳng, chỉ request crawl qua proxy.
    allow_direct_browser: bool = False
    # Truyền redis_cache vào new_context (Facebook cần để đọc danh tính đã lưu).
    context_needs_cache: bool = False


def get_authenticated_context(
    spec: AuthContextSpec,
    pw: Playwright,
    redis_cache: RedisCache,
    headless: bool | None,
    force_manual: bool = False,
    prefer_account: str | None = None,
):
    """Logic đăng nhập/dùng lại session dùng chung cho mọi luồng bootstrap (search, comments, ...). Chọn tài khoản mà lượt chạy này
    đóng vai - xoay vòng qua các dòng đang bật trong platform_accounts, nếu không thì slot "default" cho đăng nhập tay - rồi dùng lại
    storage_state đã cache của chính tài khoản đó, import thẳng cột "cookie" của nó (bỏ qua đăng nhập bằng trình duyệt), hoặc mở
    trình duyệt có giao diện để đăng nhập một lần (--manual). Trả về (browser, context, page, account_key).

    Args:
        spec: Phần khác nhau giữa các nền tảng.
        pw: Playwright đang chạy.
        redis_cache: Client Redis.
        headless: None = tự chọn (có giao diện chỉ khi cần đăng nhập tay).
        force_manual: True = tự đăng nhập tay kể cả khi tài khoản có cookie (lần đầu gặp checkpoint).
        prefer_account: Chỉ định đích danh tài khoản.
    """
    platform = spec.platform
    if prefer_account:
        account = spec.get_account_by_key(platform, prefer_account)
        if account is None:
            raise RuntimeError(f"No {platform} account matching {prefer_account!r}")
        account_key = spec.account_key_of(account)
        # Tài khoản chỉ định đích danh (đăng nhập tay / khôi phục) cũng phải thuộc một pool, kể cả khi bỏ qua proxy.
        pool.require_account_pool(platform, account_key)
    else:
        account = spec.next_account(redis_cache)
        if account is not None:
            account_key = spec.account_key_of(account)
        elif force_manual:
            # Chỉ đăng nhập tay (--manual) mới được dùng slot "default" không có dòng tài khoản; ngoài ra không chạy tài khoản
            # nào không có pool và không có giữ chỗ proxy.
            account_key = spec.default_account_key
        else:
            pool.raise_no_account_available(platform)

    # Giữ tới hết tiến trình; job khác / đăng nhập tay cùng tài khoản phải chờ (runtime/account_lease.py).
    if account is not None:
        spec.account_lease.acquire(platform, account_key, "bootstrap", redis_cache)

    state_key = spec.state_key_tmpl.format(account=account_key)
    stored_state = redis_cache.get(state_key)
    if stored_state is not None and not is_valid_storage_state(stored_state, spec.required_cookies):
        # Bỏ cache hỏng/thiếu và chuyển sang đăng nhập mới, y như khi chưa cache gì.
        logger.warning("discarding_invalid_stored_state", account=account_key, key=state_key)
        stored_state = None

    # Trường "cookie" của tài khoản có thể mang mục giả useragent=... ghi lại trình duyệt mà nền tảng thực sự thấy lúc đăng nhập -
    # khớp nó ở đây giúp session trông nhất quán qua các lần chạy thay vì nhảy sang UA mặc định.
    account_cookies = spec.parse_cookie_header(account["cookie"]) if account and account.get("cookie") else None
    account_user_agent = spec.extract_user_agent(account_cookies) if account_cookies else None
    context_kwargs = {"user_agent": account_user_agent} if account_user_agent else {}

    if stored_state is None and account_cookies and not force_manual:
        if spec.check_cookie_quality is not None:
            spec.check_cookie_quality(account_cookies, account, account_key)
        stored_state = spec.build_storage_state(account_cookies)
        cookie_names = {c["name"] for c in stored_state["cookies"]}
        missing = [name for name in spec.required_cookies if name not in cookie_names]
        if missing:
            failure_reason = (
                f"Account {account_key!r} has a 'cookie' value but it's missing required cookie(s) "
                f"{missing} - a valid logged-in session needs at least {spec.required_cookies}."
            )
            if account is not None:
                # Cột cookie sai định dạng không bao giờ tự lành - tắt nó thay vì để nó ở trạng thái đã nhận mà chưa trả (không
                # thì next_account() giao ra ở mỗi vòng xoay rồi lại raise ở đây, âm thầm chiếm một slot LRU).
                pool.release_account(platform, account["id"], success=False, hard_failure=True, reason=failure_reason)
                logger.error("account_disabled_bad_cookie", telegram=True, platform=platform, account=account_key)
            raise RuntimeError(failure_reason)
        if spec.stamp_imported is not None:
            stored_state = spec.stamp_imported(stored_state)
        redis_cache.set(state_key, stored_state)
        logger.info(
            "imported_cookie_from_account",
            account=account_key,
            cookie_count=len(cookie_names),
            matched_user_agent=account_user_agent is not None,
        )

    need_login = stored_state is None
    # Phiên mới chỉ đến từ cookie của trình duyệt thật (02/11/2026): đăng nhập mật khẩu trong trình duyệt tự động bị từ chối.
    # --manual vẫn cho người vận hành tự đăng nhập, có người giám sát.
    if need_login and account is not None and not force_manual:
        logger.error("session_missing_import_cookie", telegram=True, platform=platform, account=account_key)
        raise RuntimeError(f"Account {account_key!r} has no session; import cookies from a real browser.")
    # Có tài khoản thật thì luôn bắt buộc proxy đã ghim (02/11/2026, cả đăng nhập --manual): một session lập trên một IP rồi phát
    # lại từ IP khác chính là chỗ lệch mà việc ghim ngăn chặn. Chỉ slot đăng nhập tay không gắn dòng tài khoản nào mới được chạy
    # không proxy khi hiện không có proxy.
    # FACEBOOK_BROWSER_DIRECT=1: thử nghiệm trên máy người vận hành, trình duyệt đi thẳng còn request crawl vẫn qua proxy đã ghim.
    # Mặc định tắt, đừng đặt trên server.
    direct = spec.allow_direct_browser and os.getenv("FACEBOOK_BROWSER_DIRECT", "").strip().lower() in ("1", "true")
    if direct:
        logger.warning("facebook_browser_direct_no_proxy", account=account_key)
    proxy_cfg = None
    if not direct:
        proxy_cfg = pool.acquire_proxy_for_account(
            platform, account_key if account else None, required=account is not None or not need_login
        )
    proxy = None
    # 24/10/2026: luôn dùng proxy đã ghim khi có - trình duyệt mở từ IP VPS rồi crawl từ proxy là đúng kiểu lệch IP mà việc ghim ngăn chặn.
    if proxy_cfg:
        proxy = {
            "server": f"http://{proxy_cfg['url']}",
            "username": proxy_cfg["username"],
            "password": proxy_cfg["password"],
        }

    if account is not None and proxy:
        pool.check_login_egress(platform, account_key, proxy, redis_cache)

    browser_headless = headless if headless is not None else not need_login
    logger.info(
        "launching_browser",
        account=account_key,
        headless=browser_headless,
        need_login=need_login,
        proxy=proxy["server"] if proxy else None,
    )
    browser = spec.launch_chromium(pw, headless=browser_headless, proxy=proxy)

    try:
        extra = {"redis_cache": redis_cache} if spec.context_needs_cache else {}
        if need_login:
            context = spec.new_context(browser, account_key=account_key, **extra, **context_kwargs)
            page = context.new_page()
            page.goto(spec.login_url)
            logger.info(
                "manual_login_required",
                account=account_key,
                hint="press Enter here once you're done logging in",
            )
            input()

            # Lỗi ở đây, rõ ràng, nếu đăng nhập không thực sự thành công - nếu không, bước tiếp theo chỉ rơi lại trang đã đăng xuất
            # và lỗi với thông báo khó hiểu thay vì vấn đề thật.
            if not any(c["name"] == spec.login_cookie for c in context.cookies()):
                debug_path = spec.base_dir / "debug_login_failed.png"
                page.screenshot(path=str(debug_path))
                # Tắt tài khoản thay vì để mọi vòng xoay sau đâm vào cùng bức tường. account có thể là None (không có dòng
                # platform_accounts) - khi đó không có gì để tắt.
                failure_reason = (
                    f"Login for account {account_key!r} did not succeed - no {spec.login_cookie} cookie present "
                    f"afterwards (wrong password, or a checkpoint/2FA prompt may have been shown instead of logging straight in)."
                )
                if account is not None:
                    pool.release_account(
                        platform, account["id"], success=False, hard_failure=True, reason=failure_reason
                    )
                    logger.error(
                        "account_disabled_checkpoint_suspected",
                        telegram=True,
                        platform=platform,
                        account=account_key,
                        debug_screenshot=str(debug_path),
                    )
                raise RuntimeError(
                    f"{failure_reason} Saved a screenshot to {debug_path} for inspection. "
                    f"Re-run with --show-browser to watch it live."
                )

            if account is not None:
                pool.release_account(platform, account["id"], success=True)
            spec.save_login_state(redis_cache, account_key, context)
        else:
            context = spec.new_context(
                browser,
                account_key=account_key,
                **extra,
                storage_state=spec.to_browser_state(stored_state),
                **context_kwargs,
            )
            page = context.new_page()

        redis_cache.set(spec.active_account_key, account_key)
        return browser, context, page, account_key
    except Exception:
        # Không có gì từ đây trở xuống trả trình duyệt về cho chỗ gọi, nên sẽ không ai khác gọi browser.close() cho nó - đóng ở đây
        # trước khi raise lại thay vì rò rỉ tiến trình Chromium ở mỗi lần đăng nhập/checkpoint thất bại.
        browser.close()
        raise
