"""
Import một phiên Facebook từ cookie lấy được ngoài Playwright (một trình duyệt đã đăng
nhập, không tự động) thẳng vào Redis - bỏ qua hẳn luồng đăng nhập tương tác/tự động.
"""

from __future__ import annotations

import base64
import copy
import json
import time
from datetime import UTC, datetime
from typing import Any
from urllib.parse import unquote

from social_crawler.clients.redis import RedisCache
from social_crawler.constants.facebook import (
    CACHE_REDIS_KEY_TMPL,
    COMMENTS_REDIS_KEY_TMPL,
    DEFAULT_ACCOUNT_KEY,
    REPLIES_REDIS_KEY_TMPL,
    STATE_REDIS_KEY_TMPL,
)
from social_crawler.core.fingerprint import upgrade_user_agent
from social_crawler.core.logger import get_logger
from social_crawler.spiders.facebook.auth.accounts import account_key as normalize_account_key

logger = get_logger(__name__)

# Một phiên Facebook đã đăng nhập cần ít nhất hai cookie này.
REQUIRED_LOGIN_COOKIES = ("c_user", "xs")

# Một số chợ mua bán tài khoản Facebook nối thêm một cookie giả "useragent" vào chuỗi cookie
# thô - không phải cookie thật, chỉ là User-Agent mã hoá base64 (+ percent) của trình duyệt
# đã thực sự dùng để đăng nhập và lấy các cookie này. Đưa session cho Facebook với một UA
# không khớp với UA nó thấy lúc đăng nhập tự nó đã là tín hiệu lệch, nên nó bị tách ra trước
# khi dựng danh sách cookie thật và được giải mã riêng để chỗ gọi khởi chạy browser context
# bằng nó.
USER_AGENT_COOKIE_KEY = "useragent"


def extract_user_agent(cookies: dict[str, str], *, upgrade: bool = True) -> str | None:
    """Lấy User-Agent thật ra từ cookie giả USER_AGENT_COOKIE_KEY, nếu có. Trả về None nếu không
    có hoặc không giải mã được (cố gắng hết mức - gợi ý UA thiếu/hỏng không đáng làm hỏng cả
    lần import). UA Chrome/Edge/Opera desktop của bản khác được nâng lên đúng bản Chromium đang chạy, GIỮ hệ điều hành
    (fingerprint.upgrade_user_agent) - trước 30/10/2026 UA đó bị bỏ hẳn và thay bằng hồ sơ ngẫu nhiên theo tài khoản,
    có khi khác cả hệ điều hành của máy đã tạo cookie."""
    raw = cookies.get(USER_AGENT_COOKIE_KEY)
    if not raw:
        return None
    try:
        user_agent = base64.b64decode(unquote(raw)).decode("utf-8")
    except Exception:  # noqa: BLE001 - giải mã User-Agent lưu trong cookie lỗi thì coi như không có
        return None
    if not upgrade:
        return user_agent
    upgraded = upgrade_user_agent(user_agent)
    if upgraded != user_agent:
        logger.info("cookie_user_agent_upgraded", original=user_agent[:160], used=upgraded)
    return upgraded


def load_exported_cookies(raw: str) -> dict[str, str] | list[dict] | str:
    """Nhận bất cứ thứ gì người dùng thực sự dán từ trình duyệt thật: JSON ({name: value} hoặc
    danh sách cookie Playwright) *hoặc* một header Cookie thô (`c_user=...; xs=...`). Người
    vận hành dashboard chép từ tab Network của DevTools thường hơn là xuất file .json;
    bootstrap.py trước đây json.loads file vô điều kiện và crash với JSONDecodeError ở ký tự 0
    với các chuỗi header đó.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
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


def parse_cookie_header(raw: str) -> dict[str, str]:
    """Parse một chuỗi header `Cookie:` thô (thứ dễ chép nhất từ DevTools của trình duyệt ->
    tab Network -> chuột phải vào một request facebook.com -> Copy -> Copy as cURL / Copy
    request headers), ví dụ
    "c_user=123; xs=abc; datr=xyz" -> {"c_user": "123", "xs": "abc", "datr": "xyz"}.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
    """
    cookies = {}
    for part in raw.split(";"):
        part = part.strip()
        if not part or "=" not in part:
            continue
        name, _, value = part.partition("=")
        cookies[name.strip()] = value.strip()
    return cookies


def build_storage_state_from_cookies(cookies: dict[str, str] | list[dict] | str) -> dict:
    """Dựng một dict storage_state Playwright từ cookie lấy được ngoài script này (một phiên
    trình duyệt đã đăng nhập). Nhận:
      - một chuỗi header `Cookie:` thô ("c_user=123; xs=abc; ...")
      - một ánh xạ {name: value} đơn giản
      - một danh sách đầy đủ các dict cookie kiểu Playwright (name/value/domain/
        path/expires/httpOnly/secure/sameSite), ví dụ xuất từ một extension quản lý
        cookie - dùng nguyên, không cần đoán gì."""
    if isinstance(cookies, str):
        cookies = parse_cookie_header(cookies)

    if isinstance(cookies, dict):
        expires = time.time() + 365 * 24 * 3600
        # Thuộc tính khớp Set-Cookie thật của facebook.com (đo 30/10/2026: datr/fr/sb đều HttpOnly; SameSite=None) -
        # trước đó datr/sb không HttpOnly (JS trang đọc được qua document.cookie, trình duyệt thật thì không) và mọi cookie
        # SameSite=Lax.
        cookie_list = [
            {
                "name": name,
                "value": value,
                "domain": ".facebook.com",
                "path": "/",
                "expires": expires,
                "httpOnly": name in _HTTP_ONLY_COOKIES,
                "secure": True,
                "sameSite": "None",
            }
            for name, value in cookies.items()
            if name.lower() != USER_AGENT_COOKIE_KEY
        ]
    else:
        cookie_list = [normalize_cookie(c) for c in cookies if isinstance(c, dict) and c.get("name")]

    names = {c["name"] for c in cookie_list}
    if "c_user" in names and "datr" not in names:
        # datr là mã thiết bị: thiếu nó Facebook coi phiên như mở trên một thiết bị mới hoàn toàn.
        logger.warning("cookie_import_missing_datr", names=sorted(names))
    return {"cookies": cookie_list, "origins": []}


_HTTP_ONLY_COOKIES = {"xs", "c_user", "fr", "datr", "sb"}
RECIPE_TTL = 7 * 86400
# Mốc (epoch giây) người vận hành đưa cookie này vào phiên: updated_at của dòng DB nếu dựng từ DB, hoặc giờ nhập nếu import tay /
# đăng nhập mới. Nằm trong storage_state; xoay cookie (merge_http_state, save_browser_state) giữ nguyên trường này.
IMPORTED_AT_KEY = "imported_at"
SESSION_CURRENT = "current"
SESSION_RELOADED = "reloaded"
SESSION_UNVERIFIED = "unverified"
RECIPE_KEY_TEMPLATES = (
    CACHE_REDIS_KEY_TMPL,
    COMMENTS_REDIS_KEY_TMPL,
    REPLIES_REDIS_KEY_TMPL,
)


def _facebook_cookies(state: dict) -> dict[str, str]:
    return {
        c["name"]: c["value"]
        for c in state.get("cookies", [])
        if "facebook.com" in str(c.get("domain", "")) and c.get("value") != "deleted"
    }


def save_http_cookies(cache, account: str, cookies: dict[str, str]) -> None:
    """HTTP vừa nhận cookie mới: cập nhật storage_state để nurture/Restore không mở lại cookie cũ. Gọi khi đang giữ lease của
    tài khoản. Giữ nguyên thuộc tính cookie và localStorage; giá trị "deleted" nghĩa là Facebook đã xoá cookie đó."""
    key = STATE_REDIS_KEY_TMPL.format(account=account)
    state = merge_http_state(cache.get(key), cookies)
    if state is not None:
        cache.set(key, state)


def merge_http_state(state: dict | None, cookies: dict[str, str]) -> dict | None:
    """Gộp thuần: giữ thuộc tính cookie, domain khác và localStorage của trình duyệt."""
    state = state if isinstance(state, dict) else {"cookies": [], "origins": []}
    if _facebook_cookies(state).get("c_user") not in (None, cookies.get("c_user")):
        return None
    merged, seen = [], set()
    for cookie in state.get("cookies", []):
        name = cookie.get("name")
        if "facebook.com" not in str(cookie.get("domain", "")) or name not in cookies:
            merged.append(cookie)
            continue
        seen.add(name)
        if cookies[name] != "deleted":
            merged.append({**cookie, "value": cookies[name]})
    added = {name: value for name, value in cookies.items() if name not in seen and value != "deleted"}
    merged += build_storage_state_from_cookies(added)["cookies"]
    return {**state, "cookies": merged}


def carry_imported_at(previous, state):
    """State mới không có IMPORTED_AT thì mượn mốc của state trước (nếu có); trả state mới, không sửa tại chỗ."""
    if not isinstance(state, dict) or IMPORTED_AT_KEY in state:
        return state
    if isinstance(previous, dict) and IMPORTED_AT_KEY in previous:
        return {**state, IMPORTED_AT_KEY: previous[IMPORTED_AT_KEY]}
    return state


def browser_storage_state(state):
    """Bản sao storage_state chỉ giữ khoá Playwright hiểu ("cookies", "origins"), bỏ các khoá của spider-hub như IMPORTED_AT_KEY.
    Dùng ở mọi chỗ nạp state từ Redis vào new_context(storage_state=...) để Playwright không gặp khoá lạ."""
    if not isinstance(state, dict):
        return state
    cleaned = {}
    for key in ("cookies", "origins"):
        if key in state:
            cleaned[key] = copy.deepcopy(state[key])
    return cleaned


def save_browser_state(cache, account: str, state: dict) -> None:
    """Lưu storage_state của trình duyệt và đưa cookie mới vào công thức query, để HTTP không phát lại cookie cũ. Gọi khi đang
    giữ lease của tài khoản. State không có c_user (phiên đã đăng xuất) không được ghi đè cookie của công thức.

    State mới không mang IMPORTED_AT (vd. storage_state của Playwright) thì giữ mốc của state đang lưu, để một lần xoay cookie
    không biến phiên thành "không rõ nguồn" và bị nạp lại từ DB."""
    state_key = STATE_REDIS_KEY_TMPL.format(account=account)
    cache.set(state_key, carry_imported_at(cache.get(state_key), state))
    cookies = _facebook_cookies(state)
    if not cookies.get("c_user"):
        return
    for template in RECIPE_KEY_TEMPLATES:
        key = template.format(account=account)
        recipe = cache.get(key)
        if not recipe or recipe.get("cookies") == cookies:
            continue
        if recipe.get("cookies", {}).get("c_user") != cookies["c_user"]:
            logger.warning("session_state_identity_mismatch", account=account, source="browser", key=key)
            continue
        cache.set(key, {**recipe, "cookies": cookies}, ttl_seconds=RECIPE_TTL)


# Extension xuất cookie (EditThisCookie, Cookie-Editor - định dạng chrome.cookies) dùng tên giá trị sameSite riêng.
_SAME_SITE = {"no_restriction": "None", "none": "None", "lax": "Lax", "strict": "Strict", "unspecified": "Lax"}


def normalize_cookie(
    cookie: dict,
    default_domain: str = ".facebook.com",
    http_only: set[str] | frozenset[str] = frozenset(_HTTP_ONLY_COOKIES),
) -> dict:
    """Một cookie kiểu Playwright hoặc kiểu extension trình duyệt -> đúng các trường Playwright nhận. Trước 30/10/2026
    danh sách được dùng nguyên: cookie xuất từ extension (sameSite "no_restriction", expirationDate, hostOnly, storeId...)
    làm new_context() lỗi "expected one of (Strict|Lax|None)" - nhập cookie dạng JSON của người bán luôn hỏng."""
    same_site = str(cookie.get("sameSite") or "").strip()
    if cookie.get("session"):
        expires = -1
    else:
        expires = cookie.get("expires", cookie.get("expirationDate", time.time() + 365 * 24 * 3600))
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


def import_cookies(cookies: dict[str, str] | list[dict] | str, account: str | None = None) -> None:
    """Nhập snapshot phiên khai báo rõ. Giữ UA gốc của nó, không bao giờ nâng cấp.

    Nhập phiên làm vô hiệu cache query/danh tính cũ; thiếu metadata gốc thì phải
    đăng nhập/thiết lập rõ ràng thay vì gán danh tính trình duyệt của phiên trước cho cookie mới.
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
    from social_crawler.runtime import account_lease

    cache = RedisCache()
    from social_crawler.spiders.facebook.auth.identity import IDENTITY_KEY, ua_system

    raw = parse_cookie_header(cookies) if isinstance(cookies, str) else cookies
    origin_ua = extract_facebook_user_agent(raw) if isinstance(raw, dict) else None
    origin_system = ua_system(origin_ua) if origin_ua else None
    from social_crawler.accounts.session_quality import assess
    from social_crawler.db import account_events

    # Thiếu UA vẫn nhập được: phiên chưa dùng được cho tới khi có UA gốc (xem docstring, seed từ chối ở bước sau). Danh sách
    # cookie xuất từ extension không đánh giá ở đây vì chưa thành dict.
    if isinstance(raw, dict):
        quality = assess(raw, origin_ua, key)
        problems = [problem for problem in quality.problems if problem != "missing_user_agent"]
        if problems:
            account_events.record("facebook", key, "cookie_refused", problems=problems, **quality.facts)
            raise RuntimeError(f"Cookie refused: {', '.join(problems)}")
    with account_lease.hold("facebook", key, "cookie_import", cache):
        for template in RECIPE_KEY_TEMPLATES:
            cache.delete(template.format(account=key))
        cache.delete(IDENTITY_KEY.format(account=key))
        if origin_ua:
            cache.set(IDENTITY_KEY.format(account=key), {"user_agent": origin_ua, "system": origin_system})
        save_browser_state(cache, key, {**storage_state, IMPORTED_AT_KEY: time.time()})
    logger.info("imported_cookies", account=key, cookie_count=len(cookie_names), names=sorted(cookie_names))


def extract_facebook_user_agent(cookies: dict[str, str]) -> str | None:
    """Giữ danh tính đã nhập; độ tương thích được kiểm trước khi gửi request Facebook.

    Returns:
        Chuỗi tìm được hoặc `None` khi không tạo được kết quả.
    """
    return extract_user_agent(cookies, upgrade=False)


def db_time_to_epoch(value) -> float | None:
    """Cột thời gian D1 (chuỗi ISO-8601, có thể đuôi "Z") -> epoch giây. None khi trống hoặc không đọc được."""
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.timestamp()


def rebuild_session_from_cookie_header(cache, account: str, cookie_header: str, imported_at: float) -> bool:
    """Dựng lại phiên Redis từ chuỗi cookie của DB, y như import_cookies: xoá recipe + danh tính cũ, đặt danh tính theo UA trong
    cookie, lưu storage_state kèm mốc imported_at. Trả False (không đụng gì) khi cookie thiếu c_user/xs. Gọi khi đang giữ lease."""
    from social_crawler.spiders.facebook.auth.identity import IDENTITY_KEY, ua_system

    raw = parse_cookie_header(cookie_header)
    if not raw.get("c_user") or not raw.get("xs"):
        return False
    storage_state = build_storage_state_from_cookies(raw)
    origin_ua = extract_facebook_user_agent(raw)
    for template in RECIPE_KEY_TEMPLATES:
        cache.delete(template.format(account=account))
    cache.delete(IDENTITY_KEY.format(account=account))
    if origin_ua:
        try:
            origin_system = ua_system(origin_ua)
        except Exception:  # noqa: BLE001 - UA lạ thì seed sẽ từ chối ở bước kiểm transport, không chặn việc nạp cookie
            origin_system = None
        cache.set(IDENTITY_KEY.format(account=account), {"user_agent": origin_ua, "system": origin_system})
    save_browser_state(cache, account, {**storage_state, IMPORTED_AT_KEY: imported_at})
    return True


def stale_state_reason(state: Any, row: dict[str, Any]) -> str | None:
    """Lý do phiên Redis (`state` = storage_state) KHÔNG còn đáng tin so với dòng DB `row`, hoặc None khi phiên không cũ hơn DB:
    "state_without_timestamp" (phiên cũ không ghi mốc imported_at) hoặc "db_cookie_newer" (người vận hành vừa đưa cookie mới vào
    DB, updated_at mới hơn mốc phiên). Dùng chung cho ensure_session_current (dựng lại phiên từ DB) và cookie_db_sync (không ghi
    phiên cũ đè lên cookie mới của DB)."""
    state_epoch = None
    if isinstance(state, dict):
        state_epoch = state.get(IMPORTED_AT_KEY)
    if state_epoch is None:
        return "state_without_timestamp"
    db_epoch = db_time_to_epoch(row.get("updated_at"))
    if db_epoch is not None and db_epoch > float(state_epoch):
        return "db_cookie_newer"
    return None


def ensure_session_current(cache, account: str) -> str:
    """So phiên đang lưu trong Redis với dòng DB của tài khoản, vì dashboard chỉ ghi cookie mới vào DB (kèm updated_at mới) còn
    Redis của từng máy giữ nguyên. Gọi khi đang giữ lease của tài khoản.

    - SESSION_CURRENT: dùng tiếp phiên Redis (chưa có phiên, DB chưa có cookie, hoặc phiên mới hơn cookie DB).
    - SESSION_RELOADED: phiên Redis cũ hơn cookie DB (hoặc là phiên cũ không ghi mốc) nên đã bỏ và dựng lại từ cookie DB; recipe
      bị xoá, chỗ gọi phải coi như chưa có recipe.
    - SESSION_UNVERIFIED: không tra được DB hoặc cookie DB không dùng được; KHÔNG được phát lại phiên Redis (cùng tinh thần
      session_setup_blocked: lỗi DB thì chặn).

    cookie_db_sync ghi cookie xoay về DB mà không đổi updated_at, nên updated_at mới hơn mốc phiên nghĩa là người vận hành vừa
    đưa cookie mới.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        account: Tài khoản dùng cho thao tác.
    """
    from social_crawler.constants.facebook import DEFAULT_ACCOUNT_KEY
    from social_crawler.db import account_events
    from social_crawler.db.accounts import get_account_by_key

    if account == DEFAULT_ACCOUNT_KEY:
        return SESSION_CURRENT
    state = cache.get(STATE_REDIS_KEY_TMPL.format(account=account))
    has_session = bool(state)
    if not has_session:
        for template in RECIPE_KEY_TEMPLATES:
            if cache.get(template.format(account=account)):
                has_session = True
                break
    if not has_session:
        return SESSION_CURRENT
    row = get_account_by_key("facebook", account)
    if row is None:
        logger.warning("facebook_session_db_lookup_failed", account=account)
        return SESSION_UNVERIFIED
    cookie_header = row.get("cookie") or ""
    if not cookie_header:
        return SESSION_CURRENT
    db_epoch = db_time_to_epoch(row.get("updated_at"))
    reason = stale_state_reason(state, row)
    if reason is None:
        return SESSION_CURRENT
    imported_at = db_epoch if db_epoch is not None else time.time()
    if not rebuild_session_from_cookie_header(cache, account, cookie_header, imported_at):
        logger.warning("facebook_session_db_cookie_unusable", account=account, reason=reason)
        return SESSION_UNVERIFIED
    logger.info("facebook_session_reloaded_from_db", account=account, reason=reason)
    account_events.record("facebook", account, "session_reloaded_from_db", reason=reason)
    return SESSION_RELOADED
