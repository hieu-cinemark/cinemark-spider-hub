"""Làm mới chỉ qua HTTP và dò Relay ẩn danh, có dự phòng V8 giới hạn."""

from __future__ import annotations

import html
import json
import os
import re
import time
from contextlib import ExitStack
from urllib.parse import urljoin, urlsplit

from curl_cffi import requests

from social_crawler.accounts import cookie_db_sync
from social_crawler.accounts.account_warning import find_marker
from social_crawler.constants import facebook as fb
from social_crawler.core.logger import get_logger
from social_crawler.db.proxy_settings import get_setting
from social_crawler.runtime.facebook_pacing import PacedSession
from social_crawler.spiders.facebook.auth.cookies import (
    RECIPE_KEY_TEMPLATES,
    RECIPE_TTL,
    STATE_REDIS_KEY_TMPL,
    merge_http_state,
    save_http_cookies,
)

logger = get_logger(__name__)

PUBLIC_DOCS_KEY = "facebook:public_operations:v1"
RESTRICTION_ERROR_CODES = {"368", "1675004"}
RESTRICTION_PHRASES = ("rate limit exceeded", "misusing this feature")

# Facebook chuyển trang chủ sang /hacked-protection/ (13/12/2026): tín hiệu bảo mật, tài khoản nghỉ chừng này giờ.
SECURITY_REDIRECT_REST_HOURS = float(os.getenv("FACEBOOK_SECURITY_REDIRECT_REST_HOURS", "12"))
SECURITY_REDIRECT_PATH = "/hacked-protection/"
EXIT_IP_URL = "https://api.ipify.org"
EXIT_IP_TIMEOUT_SECONDS = 5


def logout_signal(headers) -> str | None:
    """Header nào báo đăng xuất. Dòng thời gian cần biết: một tên chung không phân biệt được hai tín hiệu (04/11/2026).

    Args:
        headers: Các header của yêu cầu HTTP.
    """
    values = {str(k).lower(): str(v).lower() for k, v in headers.items()}
    if re.search(r'(?:^|[,;]\s*)c_user\s*=\s*"?deleted\b', values.get("set-cookie", "")):
        return "set_cookie_c_user_deleted"
    return "set_login_logged_out" if "logged-out" in values.get("set-login", "") else None


def session_logged_out(headers) -> bool:
    return logout_signal(headers) is not None


def redirects_to_checkpoint(headers) -> bool:
    values = {str(k).lower(): str(v) for k, v in headers.items()}
    return "/checkpoint/" in values.get("location", "")


def extract_tokens(text: str) -> dict[str, str]:
    """Trích xuất `tokens`.

    Args:
        text: Văn bản đầu vào.
    """
    result = {}
    for key, patterns in {
        "fb_dtsg": [
            r'"DTSGInitialData"\s*,\s*\[\s*\]\s*,\s*\{\s*"token"\s*:\s*"([^"]+)"',
            r'"name"\s*:\s*"fb_dtsg"\s*,\s*"value"\s*:\s*"([^"]+)"',
            r'"dtsgToken"\s*:\s*"([^"]+)"',
        ],
        "lsd": [r'"LSD",\[\],\{"token":"([^"]+)"', r'"name":"lsd","value":"([^"]+)"'],
        "__rev": [r'"__rev"\s*:\s*(\d+)', r'"server_revision"\s*:\s*(\d+)'],
        "__hsi": [r'"hsi"\s*:\s*"(\d+)"'],
        # Các trường SiteData chỉ dùng khi bật FACEBOOK_FULL_BODY; chỉ có trong kết quả khi tìm thấy.
        "__hs": [r'"haste_session"\s*:\s*"([^"]+)"'],
        "__spin_r": [r'"__spin_r"\s*:\s*(\d+)'],
        "__spin_b": [r'"__spin_b"\s*:\s*"([^"]+)"'],
        "__spin_t": [r'"__spin_t"\s*:\s*(\d+)'],
        "dpr": [r'"pr"\s*:\s*(\d+(?:\.\d+)?)'],
        "__ccg": [r'"connectionClass"\s*:\s*"([^"]+)"'],
    }.items():
        for pattern in patterns:
            match = re.search(pattern, text)
            if match:
                result[key] = json.loads('"' + match[1] + '"')
                break
    return result


def classify_error(parsed) -> str | None:
    """Phân loại lỗi."""
    if not isinstance(parsed, dict):
        return None
    messages = [str(e.get("message", "")).lower() for e in (parsed.get("errors") or []) if isinstance(e, dict)]
    if any("missing_required_variable_value" in m or "variable" in m and "invalid value" in m for m in messages):
        return "schema"
    if any("graphql document with id" in m and "was not found" in m for m in messages):
        return "doc_id"
    if parsed.get("errors") or parsed.get("error"):
        return "unknown"
    return None


def is_empty_node(parsed) -> bool:
    """HTTP 200, không lỗi, nhưng `data` chỉ có `node: null` và `extensions.is_final` - "rỗng mềm" (18/11/2026, học từ
    facebook-gql-scraper). Facebook trả dạng này khi bóp nhẹ tài khoản/IP thay vì báo lỗi; bài đã xoá / không xem được cũng
    ra đúng dạng này, nên một lần đơn lẻ chưa nói lên gì.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    if not isinstance(parsed, dict) or set(parsed) != {"data", "extensions"}:
        return False
    extensions = parsed.get("extensions")
    return parsed.get("data") == {"node": None} and isinstance(extensions, dict) and extensions.get("is_final") is True


def _error_fields(parsed) -> tuple[list[str], list[str]]:
    """(mã lỗi, câu thông báo) chỉ từ trường lỗi có cấu trúc - không đọc `data` hay HTML, nơi có sẵn nội dung bài viết và
    chuỗi giao diện trong bundle."""
    if not isinstance(parsed, dict):
        return [], []
    errors = [e for e in (parsed.get("errors") or []) if isinstance(e, dict)]
    codes = [str(parsed.get("error"))] if parsed.get("error") else []
    texts = [str(parsed[k]) for k in ("errorSummary", "errorDescription") if parsed.get(k)]
    for error in errors:
        codes += [str(error[k]) for k in ("code", "api_error_code") if error.get(k)]
        texts += [str(error[k]) for k in ("message", "summary", "description") if error.get(k)]
    return codes, texts


def restriction_signal(parsed) -> str | None:
    """Tín hiệu Facebook đang hạn chế tài khoản trong phản hồi GraphQL. Mã và câu chữ lấy theo tài liệu/ghi nhận công khai,
    chưa bắt được mẫu thật trên hệ thống này (03/11/2026) - bổ sung từ log graphql_error_unclassified."""
    codes, texts = _error_fields(parsed)
    code = next((c for c in codes if c in RESTRICTION_ERROR_CODES), None)
    if code:
        return f"error_{code}"
    text = " ".join(texts)
    lowered = text.lower()
    return next((p for p in RESTRICTION_PHRASES if p in lowered), None) or find_marker(text)


def error_summary(parsed) -> dict[str, list[str]]:
    codes, texts = _error_fields(parsed)
    return {"codes": codes[:5], "messages": [t[:120] for t in texts[:5]]}


def check_security_errors(client, response) -> None:
    """Chỉ xét trường lỗi có cấu trúc; không bao giờ coi nội dung người dùng là tín hiệu bảo mật.

    Args:
        client: Client thực hiện yêu cầu.
        response: Phản hồi nhận được từ dịch vụ.
    """
    from social_crawler.spiders.common.comet_errors import (
        AccountRestrictedError,
        GraphQLResponseError,
        SessionExpiredError,
        is_checkpoint_response,
    )
    from social_crawler.spiders.common.comet_parse import parse_graphql_response

    text = getattr(response, "text", None)
    if not isinstance(text, str):
        return
    try:
        parsed = parse_graphql_response(text, strict=True)
    except GraphQLResponseError:
        return
    if is_checkpoint_response(parsed):
        client._raise_checkpoint(parsed)
    if isinstance(parsed, dict) and str(parsed.get("error")) in {"1357001", "1357004"}:
        client._drop_rejected_session("Explicit logged-out error in response body")
        raise SessionExpiredError("Facebook explicitly logged this session out; requests stopped")
    if signal := restriction_signal(parsed):
        client._rest_restricted_account(signal)
        raise AccountRestrictedError("Facebook restricted this session; requests stopped")


def operations_in_script(text: str) -> dict[str, str]:
    # ID chỉ thuộc module thao tác Relay của chính nó; không bao giờ đoán ID của module bên cạnh.
    result = {}
    for match in re.finditer(r'__d\(\s*"(\w+)_facebookRelayOperation"\s*,', text):
        end = text.find("__d(", match.end())
        module = text[match.end() : end if end != -1 else len(text)]
        identifier = re.search(r'(?:exports\s*=|\b[a-zA-Z_$][\w$]*\s*=)\s*"(\d{10,})"', module[:2000])
        if identifier:
            result[match[1]] = identifier[1]
    for name, identifier in re.findall(r'"(\w+)_facebookRelayOperation"\s*:\s*"(\d{10,})"', text):
        result[name] = identifier
    return result


def public_proxy(proxy_id: int | None = None):
    if proxy_id is None:
        proxy_id = int(get_setting("fb_public_discovery_proxy_id"))
    from social_crawler.constants import META_PLATFORMS
    from social_crawler.db import d1_pool
    from social_crawler.runtime.pool import build_proxy_url

    row, meta = d1_pool.public_proxy_row(proxy_id)
    if not row:
        raise RuntimeError("Public discovery proxy is missing or disabled")
    # Không bao giờ mượn đường ra của tài khoản Meta: proxy facebook/threads, hay dòng khác trỏ cùng cổng với chúng.
    if row.get("platform") in META_PLATFORMS or meta:
        raise RuntimeError("Public discovery proxy is used by Meta accounts")
    return build_proxy_url({"url": row["proxy_url"], "username": row.get("username"), "password": row.get("password")})


def discover_public(cache, *, proxy_id=None, pages=None) -> dict[str, str]:
    """Dò các Doc ID công khai của Facebook bằng phiên khách qua proxy `public` (tải script, chạy các factory module
    bằng V8) và lưu vào Redis `PUBLIC_DOCS_KEY` 24 giờ. Có cooldown 30 phút giữa hai lần dò (đang cooldown thì trả
    bản đã lưu); trả `{tên operation: doc_id}`."""
    from social_crawler.spiders.facebook.auth.operation_fallback import V8Operations, script_urls
    from social_crawler.spiders.facebook.auth.sdk_fallback import enabled

    # Dò thất bại cũng phải chờ nguội: nhiều job không được tải bundle công khai lặp đi lặp lại.
    if not cache.set_nx("facebook:public_discovery_cooldown", 1, ttl_seconds=1800):
        return (cache.get(PUBLIC_DOCS_KEY) or {}).get("operations", {})
    proxy = public_proxy(proxy_id)
    deadline = time.monotonic() + 75
    found = {}
    # Hũ cookie riêng, rỗng: không cache tài khoản, cookie, header xác thực hay trạng thái trình duyệt.
    with (
        ExitStack() as cleanup,
        requests.Session(impersonate="chrome", proxies={"http": proxy, "https": proxy}, trust_env=False) as client,
    ):
        runtime = None

        def fetch(url):
            for _ in range(4):
                host = urlsplit(url)
                if (
                    host.scheme != "https"
                    or host.port not in (None, 443)
                    or host.username
                    or host.password
                    or not (
                        host.hostname in ("www.facebook.com", "facebook.com", "m.facebook.com")
                        or (host.hostname or "").endswith(".fbcdn.net")
                    )
                ):
                    raise RuntimeError("Public discovery URL is outside allowed hosts")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Public discovery deadline reached")
                client.cookies.clear()
                response = client.get(url, timeout=min(15, remaining), allow_redirects=False)
                if response.status_code in (301, 302, 303, 307, 308):
                    url = urljoin(url, response.headers.get("location", ""))
                    continue
                response.raise_for_status()
                if len(response.content) > 5_000_000:
                    raise RuntimeError("Public discovery response is too large")
                return response.text
            raise RuntimeError("Too many public discovery redirects")

        scripts = []
        for page in pages or [
            "https://www.facebook.com/",
            "https://www.facebook.com/search/posts/?q=cinema",
            "https://www.facebook.com/Cristiano/",
        ]:
            try:
                text = fetch(page)
            except (requests.RequestsError, RuntimeError, TimeoutError) as exc:
                logger.warning(
                    "public_doc_page_unavailable", status=getattr(getattr(exc, "response", None), "status_code", None)
                )
                continue
            found.update(operations_in_script(text))
            scripts.extend(script_urls(text, page))
        for src in list(dict.fromkeys(scripts))[:30]:
            src = html.unescape(src.replace("\\/", "/"))
            try:
                source = fetch(urljoin("https://www.facebook.com/", src))
            except requests.RequestsError, RuntimeError, TimeoutError:
                continue  # bundle script tải lỗi: dò tiếp các bundle còn lại
            found.update(operations_in_script(source))
            if not enabled():
                continue
            if runtime is None:
                runtime = V8Operations()
                cleanup.callback(runtime.close)
            operations = runtime.collect(source)
            if operations is None:
                logger.warning("public_doc_v8_stopped", proxy_id=proxy_id)
                break
            found.update(operations)
    if not found:
        logger.warning("public_doc_discovery_empty", proxy_id=proxy_id)
        return {}
    cache.set(PUBLIC_DOCS_KEY, {"captured_at": time.time(), "operations": found}, ttl_seconds=86400)
    return found


def save_tokens(client, tokens: dict[str, str]) -> None:
    """Lưu `tokens`."""
    from social_crawler.spiders.facebook.auth.sdk_fallback import full_body_enabled

    if not full_body_enabled():
        # Cờ tắt: không lưu các trường chỉ dành cho body đầy đủ, để body gửi đi giữ nguyên như cũ.
        tokens = {key: value for key, value in tokens.items() if key not in fb.FULL_BODY_ONLY_FIELDS}
    cookies = dict(client._cache["cookies"])
    jar = client._session.cookies.get_dict()
    if isinstance(jar, dict):
        if jar.get("c_user", cookies.get("c_user")) != cookies.get("c_user"):
            raise RuntimeError("HTTP response changed account identity; refusing to save")
        cookies.update(jar)
    removed = client._session.removed_cookies() if isinstance(client._session, PacedSession) else set()
    cookies.update(dict.fromkeys(removed, "deleted"))
    save_http_cookies(client._redis, client._account, cookies)
    cookies = {name: value for name, value in cookies.items() if value != "deleted"}
    for template in RECIPE_KEY_TEMPLATES:
        key = template.format(account=client._account)
        recipe = client._redis.get(key)
        if not recipe:
            continue
        recipe = {
            **recipe,
            "body_static": {**recipe.get("body_static", {}), **tokens},
            "cookies": cookies,
            "http_refreshed_at": time.time(),
        }
        client._redis.set(key, recipe, ttl_seconds=RECIPE_TTL)
    # Giữ dấu vân tay đã chuẩn hoá của client: công thức trong Redis mang UA/Client Hints lúc bắt.
    client._cache = {
        **client._cache,
        "body_static": {**client._cache["body_static"], **tokens},
        "cookies": cookies,
        "http_refreshed_at": time.time(),
    }


def persist_response_cookies(client) -> None:
    """Chỉ sau khi kiểm response. Gia hạn cookie không gia hạn tuổi token GraphQL.

    Args:
        client: Client thực hiện yêu cầu.
    """
    if not isinstance(client._session, PacedSession) or getattr(client, "_session_dead", False):
        return
    current = client._cache.get("cookies") or {}
    jar = client._session.cookies.get_dict()
    if jar.get("c_user") != current.get("c_user"):
        raise RuntimeError("HTTP cookie identity changed; refusing to save")
    cookies = {**current, **jar}
    for name in client._session.removed_cookies():
        cookies.pop(name, None)
    if cookies == current:
        return
    state_key = STATE_REDIS_KEY_TMPL.format(account=client._account)
    state = merge_http_state(
        client._redis.get(state_key), {**cookies, **dict.fromkeys(set(current) - set(cookies), "deleted")}
    )
    if state is None:
        raise RuntimeError("Saved browser state belongs to another identity")
    entries = {state_key: (state, None)}
    for template in RECIPE_KEY_TEMPLATES:
        key = template.format(account=client._account)
        recipe = client._redis.get(key)
        if not recipe:
            continue
        if recipe.get("cookies", {}).get("c_user") != current.get("c_user"):
            raise RuntimeError("Saved recipe belongs to another identity")
        entries[key] = ({**recipe, "cookies": cookies}, RECIPE_TTL)
    client._ensure_lease()
    client._redis.set_many(entries)
    client._cache = {**client._cache, "cookies": cookies}
    # Mac và VPS mỗi máy một Redis: ghi cả về DB để máy dựng phiên sau không phát lại cookie gốc đã cũ.
    cookie_db_sync.sync(client._redis, client._account, cookies)


def forget_removed_cookies(client, removed: set[str]) -> None:
    """Server vừa xoá cookie: ghi ngay vào mọi recipe và storage state, nếu không job sau sẽ gửi lại đúng giá trị đó. Không đụng
    http_refreshed_at vì đây không phải một lần làm mới phiên."""
    current = dict(client._cache.get("cookies") or {})
    # save_http_cookies kiểm tra c_user để không ghi nhầm tài khoản, nên c_user phải còn giá trị thật ở đây.
    save_http_cookies(client._redis, client._account, {**current, **dict.fromkeys(removed - {"c_user"}, "deleted")})
    for template in RECIPE_KEY_TEMPLATES:
        key = template.format(account=client._account)
        recipe = client._redis.get(key)
        if recipe and recipe.get("cookies"):
            kept = {name: value for name, value in recipe["cookies"].items() if name not in removed}
            client._redis.set(key, {**recipe, "cookies": kept}, ttl_seconds=RECIPE_TTL)
    client._cache = {**client._cache, "cookies": {k: v for k, v in current.items() if k not in removed}}


def measure_exit_ip(client) -> str | None:
    """IP thoát hiện tại của proxy mà client đang dùng, đo bằng một request riêng (không cookie, không qua PacedSession) nên
    không tính vào hạn mức hay nhịp request Facebook. Không bao giờ ném lỗi; không đo được thì trả None.

    Args:
        client: Client thực hiện yêu cầu.
    """
    proxy_cfg = getattr(client, "_proxy_cfg", None)
    if not proxy_cfg:
        return None
    try:
        from social_crawler.runtime.pool import build_proxy_url

        proxy_url = build_proxy_url(proxy_cfg)
        response = requests.get(
            EXIT_IP_URL,
            proxies={"http": proxy_url, "https": proxy_url},
            timeout=EXIT_IP_TIMEOUT_SECONDS,
        )
        if response.status_code != 200:
            return None
        text = response.text.strip()
        if text:
            return text[:64]
        return None
    except Exception as exc:  # noqa: BLE001 - đo IP chỉ để ghi log, không được làm hỏng lượt làm mới
        logger.warning("facebook_exit_ip_unavailable", error_type=type(exc).__name__)
        return None


def rest_security_redirect(client, location: str, proxy_url: str | None, exit_ip: str | None) -> None:
    """Facebook chuyển sang /hacked-protection/: cho tài khoản nghỉ SECURITY_REDIRECT_REST_HOURS giờ, báo Telegram, ghi sự kiện
    và nhả khỏi làn. Phiên vẫn hợp lệ nên giữ nguyên cookie/storage_state, không ghi "dead"."""
    from datetime import UTC, datetime, timedelta

    from social_crawler.db import account_events
    from social_crawler.db.accounts import rest_account_until
    from social_crawler.runtime.lanes import release_account

    client._session_dead = True
    account = getattr(client, "_account", None)
    until = datetime.now(tz=UTC) + timedelta(hours=SECURITY_REDIRECT_REST_HOURS)
    rested = rest_account_until("facebook", account, until)
    account_events.record(
        "facebook",
        account,
        "security_redirect",
        location=location,
        proxy=proxy_url,
        exit_ip=exit_ip,
        rest_hours=SECURITY_REDIRECT_REST_HOURS if rested else None,
    )
    logger.error(
        "facebook_security_redirect_account_rested",
        telegram=True,
        account=account,
        location=location,
        proxy=proxy_url,
        exit_ip=exit_ip,
        rest_hours=SECURITY_REDIRECT_REST_HOURS if rested else None,
    )
    if client._redis.get(client.ACTIVE_ACCOUNT_REDIS_KEY) == account:
        client._redis.delete(client.ACTIVE_ACCOUNT_REDIS_KEY)
    release_account(account, client._redis)


def refresh(client) -> bool:
    """Làm mới token phiên bằng một GET trang chủ Facebook với cookie của client, không theo chuyển hướng. Trả True khi trang
    trả đúng tài khoản (USER_ID khớp c_user) và có fb_dtsg, rồi lưu token; trả False khi bị chuyển hướng (ghi lại nơi chuyển tới)
    hoặc trang không chứng minh được đã đăng nhập. Tín hiệu đăng xuất / checkpoint / hạn chế thì ném lỗi tương ứng.

    Args:
        client: Client thực hiện yêu cầu.
    """
    from social_crawler.spiders.common.comet_errors import TRANSPORT_ERRORS, AccountRestrictedError
    from social_crawler.spiders.facebook.auth.sdk_fallback import check_response, raise_network_stop

    client._throttle()
    try:
        response = client._session.get(
            "https://www.facebook.com/",
            cookies=client._cache["cookies"],
            headers=client._html_headers(),
            timeout=client.REQUEST_TIMEOUT,
            allow_redirects=False,
        )
    except TRANSPORT_ERRORS as exc:
        raise_network_stop(client, exc)
    client._check_session_headers(response)
    if 300 <= response.status_code < 400:
        # Ghi nơi Facebook chuyển tới (bỏ query) và máy/proxy: 302 về /login, /checkpoint hay chỉ đổi tên miền là ba lỗi khác nhau.
        from social_crawler.db import account_events
        from social_crawler.spiders.common.comet_errors import url_without_query

        location = url_without_query(dict(response.headers).get("location", ""))
        proxy_url = None
        proxy_cfg = getattr(client, "_proxy_cfg", None)
        if proxy_cfg:
            proxy_url = proxy_cfg.get("url")
        # Facebook đánh giá từng request theo IP thoát của proxy xoay lúc đó, nên ghi lại IP ngay sau khi bị chuyển hướng.
        exit_ip = measure_exit_ip(client)
        logger.warning(
            "facebook_http_refresh_redirected",
            status=response.status_code,
            location=location,
            proxy=proxy_url,
            exit_ip=exit_ip,
        )
        account_events.record(
            "facebook",
            getattr(client, "_account", None),
            "http_refresh_redirected",
            status=response.status_code,
            location=location,
            proxy=proxy_url,
            exit_ip=exit_ip,
        )
        if SECURITY_REDIRECT_PATH in urlsplit(location).path:
            rest_security_redirect(client, location, proxy_url, exit_ip)
            raise AccountRestrictedError("Facebook redirected to hacked-protection; account rested")
        return False
    check_response(client, response)
    tokens = extract_tokens(response.text)
    # Có token chưa chứng minh đã đăng nhập; từ chối trang login/checkpoint.
    identity = re.search(r'"USER_ID"\s*:\s*"(\d+)"', response.text)
    if not identity or identity[1] != str(client._cache["cookies"].get("c_user")) or not tokens.get("fb_dtsg"):
        return False
    save_tokens(client, tokens)
    return True


def main():
    """Chạy điểm vào của công cụ dòng lệnh."""
    import argparse

    from social_crawler.clients.redis import RedisCache

    parser = argparse.ArgumentParser(description="Discover public Relay IDs without account cookies")
    parser.add_argument("--proxy-id", type=int, default=None, help="mặc định: setting fb_public_discovery_proxy_id")
    args = parser.parse_args()
    operations = discover_public(RedisCache(), proxy_id=args.proxy_id)
    targets = {
        name: identifier
        for name, identifier in operations.items()
        if any(part in name.lower() for part in ("search", "comments", "depth1", "depth2"))
    }
    print(json.dumps({"operations_found": len(operations), "target_operations": targets}, ensure_ascii=False))


if __name__ == "__main__":
    main()
