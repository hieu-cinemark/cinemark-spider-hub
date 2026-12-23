"""Bình luận công khai ẩn danh, chuyển thể từ bsho5/fbgql (MIT; licenses/fbgql-MIT.txt).

Tham chiếu: 28e03ae84012be44d37a67014fcfcfcc420c9ee9, Doc ID tháng 7/2026.
Không chọn tài khoản, không cookie/token tài khoản, trình duyệt, giả vân tay hay dự phòng đăng nhập.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import time
import uuid

import requests
from curl_cffi import requests as cffi_requests

from social_crawler.clients.redis import RedisCache
from social_crawler.constants.facebook import GRAPHQL_URL
from social_crawler.core.fingerprint import CURL_CFFI_IMPERSONATE_TARGET
from social_crawler.core.vn_time import vn_day_key
from social_crawler.db.proxy_settings import SettingsUnavailable, get_setting
from social_crawler.runtime.exit_pool import Exit, ExitPool
from social_crawler.spiders.common.comet_parse import parse_graphql_response
from social_crawler.spiders.facebook.auth.http_refresh import public_proxy

OPERATIONS = {"comments": "CommentsListComponentsPaginationQuery", "replies": "Depth1CommentsListPaginationQuery"}
DEFAULT_DOC_IDS = {"comments": "27806180149070312", "replies": "27888228590762910"}
PROVIDERS = {
    "__relay_internal__pv__CometUFICommentAutoTranslationTyperelayprovider": "ORIGINAL",
    "__relay_internal__pv__CometUFICommentAvatarStickerAnimatedImagerelayprovider": False,
    "__relay_internal__pv__CometUFICommentActionLinksRewriteEnabledrelayprovider": False,
    "__relay_internal__pv__IsWorkUserrelayprovider": False,
}


class PublicCommentsError(RuntimeError):
    pass


class PublicTemporaryError(PublicCommentsError):
    pass


class PublicQueryStale(PublicCommentsError):
    pass


class PublicSchemaChanged(PublicCommentsError):
    pass


class PublicAccessUnavailable(PublicCommentsError):
    pass


class PublicNodeMissing(PublicAccessUnavailable):
    """GraphQL trả `node: null`: id hỏi không trỏ tới bài nào khách xem được (bài riêng tư, hoặc feedback id sai)."""


class PublicRateLimited(PublicAccessUnavailable):
    """GraphQL trả HTTP 200 kèm lỗi 1675004 "Rate limit exceeded": IP proxy bị Facebook giới hạn."""


def public_mode(request: dict) -> bool:
    # Job cũ vẫn là job chỉ định tài khoản. Không bao giờ biến phiên đăng nhập đã chết thành ẩn danh.
    return (
        request.get("platform") == "facebook"
        and request.get("type") == "comments"
        and request.get("access_mode") == "anonymous"
    )


def numeric_post_id(value: str) -> str:
    value = str(value)
    if value.isascii() and value.isdigit():
        return value
    parts = value.split("_")
    if len(parts) == 2 and all(p.isascii() and p.isdigit() for p in parts):
        return parts[1]
    raise PublicCommentsError("Anonymous comments require the numeric post ID recorded in the database")


# Feedback id thật của bài (02/12/2026). Từ ~06/11 Facebook không còn nhận id ghép base64("feedback:<số bài>") - truy vấn
# trả `node: null` cho mọi bài, bình luận ngừng về suốt gần 4 tuần. Id đúng nay dạng base64("feedback:pfbid...") và
# khác cả pfbid trên URL, nên phải đọc từ trang bài (HTML khách xem được có sẵn nó). Đã kiểm 02/12 với bài rapphim.vn:
# id lấy từ HTML cho đúng danh sách bình luận như thư viện XD-MHLOO/facebook-gql-scraper (MIT) lấy qua GraphQL.
FEEDBACK_CACHE_TTL_SECONDS = 30 * 86400
MAX_FEEDBACK_CANDIDATES = 3
_FEEDBACK_TOKEN = re.compile(r'"(ZmVlZGJhY2s6[A-Za-z0-9+/=]+)"')
HTML_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
}


def legacy_feedback_id(post_id: str) -> str:
    """Id ghép kiểu cũ - chỉ còn là phương án cuối khi không đọc được trang bài.

    Args:
        post_id: Mã định danh bài viết.
    """
    return base64.b64encode(f"feedback:{numeric_post_id(post_id)}".encode()).decode()


def feedback_cache_key(post_id: str) -> str:
    return f"facebook:public_comments:feedback:{numeric_post_id(post_id)}"


def post_page_url(post_url: str) -> str:
    """URL trang bài cho khách: đưa web./m./mbasic. về www. (cùng nội dung, ít bị chuyển hướng đăng nhập hơn).

    Args:
        post_url: Địa chỉ URL của bài viết.
    """
    return re.sub(r"^https?://(?:web|m|mbasic)\.facebook\.com", "https://www.facebook.com", str(post_url).strip())


def feedback_candidates(html: str, post_id: str, limit: int = MAX_FEEDBACK_CANDIDATES) -> list[str]:
    """Các feedback id trong HTML trang bài, đúng thứ tự thử: id nằm cạnh `"post_id":"<số bài>"` trước (chính là bài),
    còn lại theo thứ tự xuất hiện (trang còn chứa feedback của bài gợi ý). Tối đa `limit` id để giới hạn số request.

    Args:
        html: Mã nguồn HTML của trang.
        post_id: Mã định danh bài viết.
        limit: Số mục tối đa cần lấy hoặc xử lý (mặc định `MAX_FEEDBACK_CANDIDATES`).
    """
    marker = f'"post_id":"{numeric_post_id(post_id)}"'
    near, rest, seen = [], [], set()
    for match in _FEEDBACK_TOKEN.finditer(html):
        token = match.group(1)
        if token in seen:
            continue
        seen.add(token)
        window = html[max(0, match.start() - 1500) : match.end() + 1500]
        (near if marker in window else rest).append(token)
    return (near + rest)[:limit]


def payload(kind, identifier, doc_id, cursor=None, expansion_token=None):
    variables = {
        "feedLocation": "POST_PERMALINK_DIALOG",
        "focusCommentID": None,
        "scale": 2,
        "useDefaultActor": False,
        "id": identifier,
        **PROVIDERS,
    }
    if kind == "comments":
        variables.update(
            commentsAfterCount=-1,
            commentsAfterCursor=cursor,
            commentsBeforeCount=None,
            commentsBeforeCursor=None,
            commentsIntentToken="REVERSE_CHRONOLOGICAL_UNFILTERED_INTENT_V1",
        )
    elif kind == "replies":
        variables.update(
            clientKey=None,
            expansionToken=expansion_token,
            repliesAfterCount=-1 if cursor else None,
            repliesAfterCursor=cursor,
            repliesBeforeCount=None,
            repliesBeforeCursor=None,
        )
    else:
        raise ValueError("Unsupported public operation")
    return {
        "av": "0",
        "__user": "0",
        "__a": "1",
        "fb_dtsg": "",
        "doc_id": doc_id,
        "variables": json.dumps(variables, separators=(",", ":")),
    }


def parse_page(text, kind):
    """Đọc một phản hồi GraphQL công khai của bình luận (`kind` = "comments" hoặc "replies") và trả `(nodes,
    page_info)`. Bỏ tiền tố `for(;;);`. Phản hồi không phải JSON/đối tượng, thiếu connection, thiếu metadata phân
    trang hoặc con trỏ vô lý thì ném `PublicSchemaChanged` (Facebook đã đổi cấu trúc: phải sửa code); Facebook từ
    chối thì `PublicAccessUnavailable`; Doc ID không còn thì `PublicQueryStale`; lỗi nghiêm trọng khác thì
    `PublicCommentsError`. Riêng mã lỗi 1675012 trả None để chỗ gọi thử lại có giới hạn với cùng con trỏ (không bao
    giờ coi là hết bài)."""
    if text.lstrip().startswith("for(;;);"):
        text = text.lstrip().removeprefix("for(;;);")
    try:
        data = parse_graphql_response(text)
    except ValueError, RuntimeError:
        raise PublicSchemaChanged("Public GraphQL returned non-JSON data") from None
    if not isinstance(data, dict):
        raise PublicSchemaChanged("Public GraphQL response is not an object")
    if data.get("error"):
        raise PublicAccessUnavailable(f"Public GraphQL refused the request (code={data['error']}); no login fallback")
    errors = data.get("errors") or []
    critical = [e for e in errors if isinstance(e, dict) and str(e.get("severity", "")).upper() != "WARNING"]
    for error in critical:
        message = str(error.get("message") or "").lower()
        if "missing_required_variable_value" in message or "variable" in message and "invalid value" in message:
            raise PublicSchemaChanged("Public query variables no longer match the server")
        if "graphql document with id" in message and "was not found" in message:
            raise PublicQueryStale("Public Doc ID no longer resolves; update registry, never bootstrap an account")
    if critical:
        if all(str(e.get("code")) == "1675012" for e in critical):
            return None  # Thử lại có giới hạn cùng con trỏ; không bao giờ coi là đã hết bài.
        if any(str(e.get("code")) == "1675004" for e in critical):
            # Đo 29/11: proxy public bị giới hạn mà trước đây rơi vào lỗi chung, từng job một đều đốt request rồi lỗi.
            raise PublicRateLimited("Public GraphQL rate limit exceeded (1675004); no login fallback")
        raise PublicCommentsError("Public GraphQL returned critical errors")
    node = (data.get("data") or {}).get("node")
    if not isinstance(node, dict):
        raise PublicNodeMissing("Post/comment is unavailable to the anonymous actor")
    if kind == "comments":
        connection = (node.get("comment_rendering_instance_for_feed_location") or {}).get("comments")
    else:
        connection = node.get("replies_connection")
    if not isinstance(connection, dict) or not isinstance(connection.get("edges"), list):
        raise PublicSchemaChanged("Expected public comment connection is missing")
    info = connection.get("page_info")
    if not isinstance(info, dict) or not isinstance(info.get("has_next_page"), bool):
        raise PublicSchemaChanged("Public comment pagination metadata is missing")
    if info["has_next_page"] and (not info.get("end_cursor") or not connection["edges"]):
        raise PublicSchemaChanged("Public pagination claims another page without usable data/cursor")
    nodes = []
    for edge in connection["edges"]:
        if not isinstance(edge, dict) or not isinstance(edge.get("node"), dict):
            raise PublicSchemaChanged("Invalid public comment edge")
        nodes.append(edge["node"])
    return nodes, info


# Chạy song song nhiều proxy (02/12/2026): setting `public_comments_proxy_ids` = "42,43" -> vòng Kafka chuyển job sang hàng đợi
# Redis này, mỗi proxy một worker (consumer/queues.run_public_comments_worker). Rỗng = một proxy `public_comments_proxy_id` như cũ.
PUBLIC_COMMENTS_QUEUE_KEY = "crawl_public_comments:facebook"
MAX_PUBLIC_COMMENT_WORKERS = 8

# Mỗi worker ghim MỘT proxy nên không chọn lối ra, chỉ dùng pool để đặt/đọc cooldown (khoá giữ nguyên tên cũ).
_pool = ExitPool(
    "public_comments",
    list,
    strikes=lambda: 1,
    cooldown_seconds=lambda: 1800,
    cooldown_key="facebook:public_comments:proxy:{key}:cooldown",
)


def _exit(proxy_id: int) -> Exit:
    return Exit(key=str(proxy_id))


def public_comment_proxy_ids() -> list[int]:
    """Id các proxy chạy song song cho bình luận công khai, theo thứ tự trong setting; [] = chế độ một proxy cũ (hoặc
    cinemark-api chưa có khoá mới)."""
    try:
        raw = get_setting("public_comments_proxy_ids")
    except SettingsUnavailable:
        return []  # cinemark-api bản cũ chưa ghi khoá này: giữ chế độ một proxy
    ids: list[int] = []
    for part in str(raw or "").replace(";", ",").split(","):
        part = part.strip()
        if part.isascii() and part.isdigit() and int(part) not in ids:
            ids.append(int(part))
    return ids[:MAX_PUBLIC_COMMENT_WORKERS]


def queue_hold_reason(cache=None, proxy_id=None) -> str | None:
    """Lý do hiện không job công khai nào chạy được, để worker giữ hàng đợi thay vì làm lỗi từng job.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác (mặc định `None`).
        proxy_id: Mã định danh proxy (mặc định `None`).
    """
    proxy_id = int(proxy_id if proxy_id is not None else get_setting("public_comments_proxy_id"))
    try:
        public_proxy(proxy_id)
    except Exception:  # noqa: BLE001 - disabled, assigned to an account, or unreadable: all block every job
        return "proxy_unavailable"
    cache = cache or RedisCache()
    scope = f"facebook:public_comments:proxy:{proxy_id}"
    if _pool.in_cooldown(cache, _exit(proxy_id)):
        return "cooldown"
    day = vn_day_key()
    if int(cache.get(f"{scope}:requests:{day}") or 0) >= int(get_setting("public_comments_daily_cap")):
        return "daily_budget"
    return None


class PublicCommentsClient:
    """Client HTTP ẩn danh (curl_cffi) đọc bình luận/reply công khai của bài Facebook qua MỘT proxy `public` ghim bằng
    id (setting `public_comments_proxy_id` trên dashboard, mặc định 29; từ chối proxy đã gán cho tài khoản). Tự giới hạn: khoảng
    nghỉ giữa request, trần request mỗi ngày và mỗi job, cooldown 30 phút khi gặp 403/429 hoặc Doc ID cũ. Không bao
    giờ dùng tài khoản hay trình duyệt để sửa lỗi - xem docs/facebook-public-comments.md."""

    def __init__(self, *, cache=None, proxy_id=None):
        """Khởi tạo `PublicCommentsClient`.

        Args:
            cache: Bộ nhớ đệm dùng cho thao tác (mặc định `None`).
            proxy_id: Mã định danh proxy (mặc định `None`).
        """
        self.cache = cache or RedisCache()
        self.proxy_id = int(proxy_id if proxy_id is not None else get_setting("public_comments_proxy_id"))
        proxy = public_proxy(
            self.proxy_id
        )  # Từ chối mọi endpoint đã gán cho bất kỳ tài khoản nào, kể cả tài khoản đang tắt.
        self.proxy_url = proxy
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.proxies = {"http": proxy, "https": proxy}
        self.interval = max(1, float(get_setting("public_comments_interval_seconds")))
        self.daily_cap = max(1, int(get_setting("public_comments_daily_cap")))
        self.max_requests = max(1, int(get_setting("public_comments_max_requests")))
        self.requests = 0
        self.doc_ids = {}
        registry = self.cache.get("facebook:public_comment_doc_ids") or {}
        discovered = (self.cache.get("facebook:public_operations:v1") or {}).get("operations", {})
        for kind, name in OPERATIONS.items():
            value = (
                os.getenv(f"FBGQL_DOC_ID_{kind.upper()}")
                or registry.get(kind)
                or discovered.get(name)
                or DEFAULT_DOC_IDS[kind]
            )
            if not isinstance(value, str) or not value.isascii() or not value.isdigit():
                self.close()
                raise PublicCommentsError("Invalid public Doc ID configuration")
            self.doc_ids[kind] = value

    def close(self):
        self.session.close()

    def _send(self, send):
        """Gửi MỘT request qua proxy công khai với đủ rào chắn: khoá proxy, cooldown, trần request mỗi job / mỗi ngày,
        khoảng nghỉ giữa request. `send()` thực hiện request và trả response."""
        scope = f"facebook:public_comments:proxy:{self.proxy_id}"
        lock, owner = f"{scope}:lock", uuid.uuid4().hex
        if not self.cache.set_nx(lock, owner, ttl_seconds=120):
            raise PublicCommentsError("Public proxy is busy or its lease cannot be verified")
        try:
            if public_proxy(self.proxy_id) != self.proxy_url:
                raise PublicAccessUnavailable("Public proxy configuration changed during the crawl")
            if _pool.in_cooldown(self.cache, _exit(self.proxy_id)):
                raise PublicAccessUnavailable("Public proxy is in cooldown; no proxy rotation or account fallback")
            if self.requests >= self.max_requests:
                raise PublicCommentsError("Public job request budget exhausted before completion")
            day = vn_day_key()
            used = self.cache.next_counter(f"{scope}:requests:{day}", 0, 2 * 86400)
            if used > self.daily_cap:
                raise PublicCommentsError("Public proxy daily budget exhausted before completion")
            last = float(self.cache.get(f"{scope}:last_request") or 0)
            delay = self.interval - (time.time() - last)
            if delay > 0:
                time.sleep(min(delay, self.interval))
            self.cache.set(f"{scope}:last_request", time.time(), ttl_seconds=86400)
            self.requests += 1
            try:
                response = send()
            except requests.RequestException, cffi_requests.RequestsError:
                raise PublicTemporaryError("Public request network failure; no account was used") from None
            if response.status_code in (403, 429):
                _pool.cooldown(self.cache, _exit(self.proxy_id), ttl_seconds=1800)
                raise PublicAccessUnavailable(f"Public access blocked (HTTP {response.status_code})")
            if response.status_code in (500, 502, 503, 504):
                raise PublicTemporaryError(f"Public server temporarily unavailable (HTTP {response.status_code})")
            if response.status_code != 200:
                raise PublicAccessUnavailable(f"Public request failed (HTTP {response.status_code})")
            return response.text
        finally:
            self.cache.delete_if_equals(lock, owner)

    def _post(self, kind, body):
        def send():
            self.session.cookies.clear()
            return self.session.post(
                GRAPHQL_URL,
                data=body,
                timeout=20,
                allow_redirects=False,
                headers={
                    "user-agent": "Mozilla/5.0",
                    "content-type": "application/x-www-form-urlencoded",
                    "origin": "https://www.facebook.com",
                    "referer": "https://www.facebook.com/",
                    "x-fb-friendly-name": OPERATIONS[kind],
                },
            )

        return self._send(send)

    def _html(self, url):
        """GET trang bài như khách (curl_cffi giả trình duyệt, cùng proxy, không cookie), chung rào chắn với GraphQL.

        Args:
            url: Địa chỉ URL cần xử lý.
        """

        def send():
            with cffi_requests.Session(
                impersonate=CURL_CFFI_IMPERSONATE_TARGET,
                proxies={"http": self.proxy_url, "https": self.proxy_url},
                trust_env=False,
            ) as session:
                return session.get(url, headers=HTML_HEADERS, timeout=25, allow_redirects=True)

        return self._send(send)

    def page(self, kind, identifier, cursor=None, expansion_token=None):
        """Một trang bình luận / reply theo feedback id `identifier`: thử lại có giới hạn khi lỗi tạm hoặc 1675012, đặt
        cooldown cho proxy khi bị giới hạn tốc độ hoặc query cũ. `node: null` ném PublicNodeMissing (id không trỏ tới bài)."""
        body = payload(kind, identifier, self.doc_ids[kind], cursor, expansion_token)
        for attempt in range(3):
            try:
                result = parse_page(self._post(kind, body), kind)
            except PublicRateLimited:
                # Như HTTP 403/429: nghỉ 30 phút để worker giữ hàng đợi thay vì làm lỗi từng job.
                _pool.cooldown(self.cache, _exit(self.proxy_id), ttl_seconds=1800)
                raise
            except PublicTemporaryError:
                if attempt >= 2:
                    _pool.cooldown(self.cache, _exit(self.proxy_id), ttl_seconds=300)
                    raise
                time.sleep(3 * (attempt + 1))
                continue
            except (PublicQueryStale, PublicSchemaChanged) as exc:
                self.cache.set(
                    f"facebook:public_comment_doc_validation:{kind}",
                    {
                        "doc_id": self.doc_ids[kind],
                        "valid": False,
                        "checked_at": time.time(),
                        "error": type(exc).__name__,
                    },
                    ttl_seconds=86400,
                )
                # Mọi job sau cũng sẽ lỗi y vậy cho tới khi sửa query.
                _pool.cooldown(self.cache, _exit(self.proxy_id), ttl_seconds=1800)
                raise
            if result is not None:
                self.cache.set(
                    f"facebook:public_comment_doc_validation:{kind}",
                    {"doc_id": self.doc_ids[kind], "valid": True, "validated_at": time.time()},
                    ttl_seconds=86400,
                )
                return result
            if attempt < 2:
                time.sleep(3 * (attempt + 1))
        _pool.cooldown(self.cache, _exit(self.proxy_id), ttl_seconds=300)
        raise PublicCommentsError("Public pagination repeatedly returned 1675012; crawl is incomplete")

    def comments(self, post_id, cursor=None, post_url=None):
        """Một trang bình luận của bài. Feedback id thật lấy từ cache; chưa có và job có `post_url` thì đọc trang bài, thử
        lần lượt các ứng viên (`node: null` -> ứng viên kế) rồi cache 30 ngày id cho ra bình luận. Không có URL, hoặc
        đọc trang lỗi tạm, thì quay về id ghép kiểu cũ.

        Args:
            post_id: Mã định danh bài viết.
            cursor: Con trỏ để tiếp tục từ lần đọc trước (mặc định `None`).
            post_url: Địa chỉ URL của bài viết (mặc định `None`).
        """
        key = feedback_cache_key(post_id)
        cached = self.cache.get(key)
        if cached:
            return self.page("comments", cached, cursor)
        legacy = legacy_feedback_id(post_id)
        if cursor is not None or not post_url:
            return self.page("comments", legacy, cursor)
        try:
            candidates = feedback_candidates(self._html(post_page_url(post_url)), post_id)
        except PublicTemporaryError:
            candidates = []  # trang bài lỗi mạng tạm: vẫn thử id ghép cũ thay vì bỏ cả job
        for token in [*candidates, legacy]:
            try:
                result = self.page("comments", token, None)
            except PublicNodeMissing:
                continue  # id này không trỏ tới bài (feedback của bài gợi ý / id ghép cũ): thử ứng viên kế
            self.cache.set(key, token, ttl_seconds=FEEDBACK_CACHE_TTL_SECONDS)
            return result
        raise PublicNodeMissing("Post/comment is unavailable to the anonymous actor")

    def replies(self, feedback_id, expansion_token, cursor=None):
        return self.page("replies", feedback_id, cursor, expansion_token)


def main():
    """Điểm vào dòng lệnh kiểm tra tay: lấy thử MỘT trang bình luận ẩn danh của `--post-id` (và một trang reply với
    `--check-replies`), in kết quả JSON; không gửi dữ liệu lên Kafka và không dùng tài khoản."""
    parser = argparse.ArgumentParser(
        description="Validate one anonymous comment page; never publish data or use an account"
    )
    parser.add_argument("--post-id", required=True)
    parser.add_argument("--proxy-id", type=int)
    parser.add_argument(
        "--check-replies", action="store_true", help="Probe one reply page if the comment page provides a reply token"
    )
    args = parser.parse_args()
    client = None
    try:
        client = PublicCommentsClient(proxy_id=args.proxy_id)
        nodes, info = client.comments(args.post_id)
        result = {
            "mode": "anonymous",
            "comments_on_page": len(nodes),
            "has_next_page": info["has_next_page"],
            "doc_ids": client.doc_ids,
            "validated_operations": ["comments"],
        }
        if args.check_replies:
            parents = [
                node
                for node in nodes
                if (node.get("feedback") or {}).get("id")
                and ((node.get("feedback") or {}).get("expansion_info") or {}).get("expansion_token")
            ]
            if parents:
                feedback = parents[0]["feedback"]
                replies, page = client.replies(feedback["id"], feedback["expansion_info"]["expansion_token"])
                result["validated_operations"].append("replies")
                result["replies_on_page"] = len(replies)
                result["reply_has_next_page"] = page["has_next_page"]
            else:
                result["reply_probe"] = "no_reply_metadata_on_this_page"
        print(json.dumps(result))
        return 0
    except PublicCommentsError as exc:
        print(json.dumps({"status": "failed", "error": type(exc).__name__, "detail": str(exc)}))
        return 1
    except Exception as exc:  # noqa: BLE001 - report type only; proxy/configuration exceptions may contain credentials
        print(json.dumps({"status": "failed", "error": type(exc).__name__}))
        return 1
    finally:
        if client:
            client.close()


if __name__ == "__main__":
    raise SystemExit(main())
