"""
Client HTTP thường (không trình duyệt) gọi lại endpoint GraphQL của Threads bằng
token/doc_id mà bootstrap.py đã cache trong Redis. threads.com chạy trên cùng stack
GraphQL Comet/Barcelona với Facebook (đã xác nhận với một request
BarcelonaPostPageStrongIdTargetQuery thật bắt được), nên mọi thứ không riêng của Threads
(thiết lập session, bóp nhịp, thử lại/backoff, tạo biến theo mẫu, parse response) nằm
trong CometGraphQLClient (xem docstring module của spiders/comet_graphql_client.py) -
file này chỉ thêm những gì thực sự riêng của Threads: header x-csrftoken/origin thêm, query
tìm kiếm và lệnh GET reply REST xác thực bằng cookie (không có lọc ngày).

Lưu ý: tên key `variables` chính xác mà query kết quả tìm kiếm thật dùng (text query /
cursor / count) chỉ biết được khi bootstrap.py đã thực sự bắt được một cái -
apply_variable_overrides chỉ ghi đè những key nào có mặt trong mẫu đã bắt, nên một phần
ghi đè không khớp gì chỉ âm thầm để nguyên phần đó của mẫu thay vì báo lỗi. Nếu kết quả
search() ngừng thay đổi với các tham số `query` khác nhau, hãy kiểm tra lại
variables_template thật đã bắt trong Redis so với các key ghi đè bên dưới.
"""

from __future__ import annotations

import random
import time
from typing import Any
from urllib.parse import urlencode

from curl_cffi import requests as curl_requests

from social_crawler.constants.threads import (
    ACTIVE_ACCOUNT_REDIS_KEY,
    ADAPTIVE_INTERVAL_MAX_SECONDS,
    CACHE_REDIS_KEY_TMPL,
    DEFAULT_ACCOUNT_KEY,
    GRAPHQL_URL,
    IG_APP_ID,
    MAX_RETRIES,
    PROFILE_DOC_ID,
    PROFILE_FRIENDLY_NAME,
    PROFILE_ROOT_FIELD,
    PROFILE_VARIABLES_TEMPLATE,
    REST_READ_UA,
    RETRY_BACKOFF_BASE_SECONDS,
    RETRY_BACKOFF_JITTER_SECONDS,
    TEXT_FEED_REPLIES_URL,
    THROTTLE_REDIS_KEY_TMPL,
)
from social_crawler.core.logger import get_logger
from social_crawler.db.knobs import KNOBS, knob
from social_crawler.runtime import pool
from social_crawler.spiders.common.comet_errors import (
    CheckpointRequiredError,
    NetworkError,
    RateLimitedError,
    SessionExpiredError,
)
from social_crawler.spiders.common.comet_graphql_client import CometGraphQLClient
from social_crawler.spiders.common.comet_parse import find_page_info

__all__ = [
    "CheckpointRequiredError",
    "NetworkError",
    "RateLimitedError",
    "SessionExpiredError",
    "ThreadsGraphQLClient",
    "find_page_info",
]

logger = get_logger(__name__)


class ThreadsGraphQLClient(CometGraphQLClient):
    """Client GraphQL Threads không trình duyệt (kế thừa `CometGraphQLClient`): phát lại request đã bootstrap qua
    curl_cffi với token/doc_id lưu trong Redis, kèm khoảng nghỉ ngẫu nhiên, thử lại có backoff và hạn mức request.
    Có tìm kiếm bài, trang kế tiếp và hồ sơ hovercard (`fetch_profile`)."""

    PLATFORM = "threads"
    REFERER_URL = "https://www.threads.com/"
    CACHE_REDIS_KEY_TMPL = CACHE_REDIS_KEY_TMPL
    ACTIVE_ACCOUNT_REDIS_KEY = ACTIVE_ACCOUNT_REDIS_KEY
    DEFAULT_ACCOUNT_KEY = DEFAULT_ACCOUNT_KEY
    GRAPHQL_URL = GRAPHQL_URL
    MAX_RETRIES = MAX_RETRIES
    # Mặc định lấy từ bảng KNOBS; giá trị đang chỉnh trên dashboard được nạp lúc khởi tạo (_load_pacing).
    MIN_REQUEST_INTERVAL_SECONDS = KNOBS["threads_request_interval_seconds"].default
    REQUEST_INTERVAL_JITTER_SECONDS = KNOBS["threads_request_jitter_seconds"].default
    LONG_PAUSE_CHANCE = KNOBS["threads_long_pause_chance"].default
    LONG_PAUSE_MIN_SECONDS = KNOBS["threads_long_pause_min_seconds"].default
    LONG_PAUSE_MAX_SECONDS = KNOBS["threads_long_pause_max_seconds"].default
    RETRY_BACKOFF_BASE_SECONDS = RETRY_BACKOFF_BASE_SECONDS
    RETRY_BACKOFF_JITTER_SECONDS = RETRY_BACKOFF_JITTER_SECONDS
    THROTTLE_REDIS_KEY_TMPL = THROTTLE_REDIS_KEY_TMPL
    ADAPTIVE_INTERVAL_MAX_SECONDS = ADAPTIVE_INTERVAL_MAX_SECONDS

    def _headers(self, friendly_name: str, lsd: str) -> dict[str, str | None]:
        headers = super()._headers(friendly_name, lsd)
        headers.update(
            {
                "origin": "https://www.threads.com",
                # /graphql/query (khác /api/graphql) bị 403 thẳng nếu thiếu cái này - đã xác nhận với một
                # request thật bắt được, nơi nó được đặt đúng bằng giá trị cookie csrftoken. Đọc từ cookie
                # lúc gửi request (không cache thành header tĩnh) vì nó phải luôn khớp với csrftoken hiện
                # hành của session.
                "x-csrftoken": self._cache["cookies"].get("csrftoken", ""),
            }
        )
        return headers

    def _load_pacing(self) -> None:
        """Nạp giãn cách request đang chỉnh ở proxy_settings (dashboard), thay cho mặc định của lớp."""
        self.MIN_REQUEST_INTERVAL_SECONDS = knob("threads_request_interval_seconds")
        self.REQUEST_INTERVAL_JITTER_SECONDS = knob("threads_request_jitter_seconds")
        self.LONG_PAUSE_CHANCE = knob("threads_long_pause_chance")
        self.LONG_PAUSE_MIN_SECONDS = knob("threads_long_pause_min_seconds")
        self.LONG_PAUSE_MAX_SECONDS = knob("threads_long_pause_max_seconds")

    def search(self, query: str, count: int = 10, cursor: str | None = None, recent: bool = False) -> dict[str, Any]:
        """Lấy một trang kết quả tìm kiếm (trang đầu khi cursor là None). recent=True = tab "Gần đây" (mới nhất trước)."""
        self._require_search_recipe()
        template = self._cache.get("variables_template")
        return self._run(
            doc_id=self._cache["doc_id"],
            friendly_name=self._cache["fb_api_req_friendly_name"],
            template=template,
            template_source="variables_template",
            overrides=_search_overrides(query, cursor, count, recent, template),
        )

    def fetch_profile(self, username: str) -> dict[str, Any] | None:
        """Hồ sơ của một @username (follower_count, ...) qua query hovercard - xem extract_profile. None = không có
        người dùng này (data.user null). Response không đúng dạng (doc_id hết hạn, errors) raise ProfileQueryError thay
        vì trả None, để chỗ gọi không ghi "không tìm thấy" cho cả hàng đợi.

        Không cần công thức bắt riêng: doc_id/biến cố định (constants PROFILE_*), còn token body (fb_dtsg, lsd, __rev,
        ...) + cookie + header là của session search mà bootstrap.py vốn đã cache."""
        from social_crawler.spiders.threads.features.profiles.extract import extract_profile

        handle = username.strip().lstrip("@")
        response = self._run(
            doc_id=PROFILE_DOC_ID,
            friendly_name=PROFILE_FRIENDLY_NAME,
            template=PROFILE_VARIABLES_TEMPLATE,
            template_source="PROFILE_VARIABLES_TEMPLATE",
            overrides={"username": handle},
            extra_headers={"x-root-field-name": PROFILE_ROOT_FIELD},
        )
        return extract_profile(response)

    def _rest_headers(self) -> dict[str, str]:
        """Header cho các lượt đọc /api/v1/text_feed/.... Không phải bộ của GraphQL: bề mặt đó muốn
        UA Chrome đã bắt; bề mặt này lại 403 với UA đó."""
        cookies = self._cache["cookies"]
        captured = self._cache.get("headers") or {}
        return {
            "accept": "application/json, text/plain, */*",
            "accept-language": captured.get("accept-language") or "en-US,en;q=0.9",
            "referer": self.REFERER_URL,
            "user-agent": REST_READ_UA,
            "x-asbd-id": captured.get("x-asbd-id") or "129477",
            "x-csrftoken": cookies.get("csrftoken", ""),
            "x-ig-app-id": captured.get("x-ig-app-id") or IG_APP_ID,
            "x-ig-www-claim": "0",
        }

    def get_text_feed_replies(self, post_id: str, count: int = 25, cursor: str | None = None) -> dict[str, Any]:
        """Một trang reply của `post_id` qua GET /api/v1/text_feed/.../replies/.

        Cùng session cookie mà search() vốn dùng - không cần bootstrap query comment riêng, không
        trình duyệt. `cursor` là paging_tokens.downward từ trang trước (None cho trang đầu; vài
        bản dump viết là downwards)."""
        params: dict[str, str] = {"count": str(count)}
        if cursor:
            params["paging_token"] = cursor
        url = f"{TEXT_FEED_REPLIES_URL.format(post_id=post_id)}?{urlencode(params)}"
        logger.info("sending_text_feed_replies_request", post_id=post_id, count=count, has_cursor=bool(cursor))
        resp = self._get_with_retry(url, self._rest_headers())

        if resp.status_code in (401, 403):
            raise SessionExpiredError(
                f"Threads rejected the text_feed replies request (status={resp.status_code}). Re-run bootstrap.py."
            )

        logger.info(
            "received_response", status_code=resp.status_code, bytes=len(resp.content), endpoint="text_feed_replies"
        )
        try:
            parsed = resp.json()
        except ValueError as exc:
            raise SessionExpiredError(
                f"Threads text_feed replies returned non-JSON (status={resp.status_code})."
            ) from exc

        if isinstance(parsed, dict) and parsed.get("message") == "checkpoint_required":
            from social_crawler.db.accounts import disable_account

            disabled = disable_account(
                self.PLATFORM, self._account, reason="checkpoint_required response during text_feed replies"
            )
            logger.error(
                "account_disabled_checkpoint_suspected" if disabled else "account_checkpoint_suspected",
                telegram=True,
                platform=self.PLATFORM,
                account=self._account,
                disabled=disabled,
                response=parsed,
            )
            raise CheckpointRequiredError(
                f"Threads returned checkpoint_required for account {self._account!r} - "
                "log in as this account through a real browser to resolve the checkpoint, then re-run bootstrap.py."
            )
        if isinstance(parsed, dict) and parsed.get("status") == "fail":
            raise SessionExpiredError(f"Threads text_feed replies failed: {parsed.get('message') or parsed}")
        if not isinstance(parsed, dict):
            raise SessionExpiredError("Threads text_feed replies returned a non-object JSON body.")
        return parsed

    def _get_with_retry(self, url: str, headers: dict[str, str]):
        """Bản GET sinh đôi của CometGraphQLClient._post_with_retry - cùng backoff cho
        429/5xx/mạng, khác method/URL (text_feed không phải GraphQL).

        Args:
            url: Địa chỉ URL cần xử lý.
            headers: Các header của yêu cầu HTTP.
        """
        last_exc: Exception | None = None
        resp = None
        stressed = False
        transient = {429, 500, 502, 503, 504}
        network_failures = 0

        for attempt in range(1, self.MAX_RETRIES + 1):
            self._throttle()  # mỗi lần gửi thật, kể cả thử lại - như CometGraphQLClient._post_with_retry
            try:
                resp = self._session.get(
                    url, headers=headers, cookies=self._cache["cookies"], timeout=self.REQUEST_TIMEOUT
                )
            except curl_requests.RequestsError as exc:
                last_exc = exc
                stressed = True
                logger.warning(
                    "request_failed",
                    platform=self.PLATFORM,
                    attempt=attempt,
                    max_retries=self.MAX_RETRIES,
                    error=exc,
                )
                self._rotate_proxy_after_network_error(attempt)
                network_failures += 1
                if network_failures >= self.NETWORK_GIVE_UP_ATTEMPTS:
                    break
            else:
                network_failures = 0
                if resp.status_code in transient:
                    stressed = True
                    logger.warning(
                        "threads_returned_error_status",
                        status_code=resp.status_code,
                        attempt=attempt,
                        max_retries=self.MAX_RETRIES,
                    )
                else:
                    self._adjust_interval(stressed=stressed)
                    self._record_proxy_outcome_once(
                        success=True
                    )  # có response = proxy chạy được (xem _post_with_retry)
                    return resp

            if attempt < self.MAX_RETRIES:
                delay = self.RETRY_BACKOFF_BASE_SECONDS * (2 ** (attempt - 1)) + random.uniform(
                    0, self.RETRY_BACKOFF_JITTER_SECONDS
                )
                logger.info("retrying", delay_seconds=round(delay, 1))
                time.sleep(delay)

        self._adjust_interval(stressed=True)
        self._record_proxy_outcome_once(success=False)

        if resp is not None and resp.status_code == 429:
            raise RateLimitedError(
                f"Threads rate-limited this request (status=429) even after {self.MAX_RETRIES} retries with backoff."
            )
        if resp is not None:
            return resp
        proxy_url = self._proxy_cfg.get("url") if self._proxy_cfg else None
        raise NetworkError(
            f"Request failed after {network_failures} consecutive network errors: {last_exc}"
        ) from pool.ProxyPoolExhaustedError(f"{self.PLATFORM} proxy {proxy_url} unreachable: {last_exc}")

    def search_next_page(self, query: str, cursor: str, count: int = 10, recent: bool = False) -> dict[str, Any]:
        """Lấy trang kế tiếp, dùng `end_cursor` từ `page_info` của trang trước (xem
        `find_page_info`). Cần bootstrap.py đã bắt được một request kết quả tìm kiếm có phân
        trang - nó tự làm việc này bằng cách cuộn trang kết quả."""
        pagination = self._cache.get("pagination")
        if pagination is None:
            raise SessionExpiredError(
                "Cache has no pagination info (no paginated search-results query was captured). "
                "Re-run bootstrap.py, which scrolls the results page to capture one."
            )
        return self._run(
            doc_id=pagination.get("doc_id"),
            friendly_name=pagination.get("fb_api_req_friendly_name"),
            template=pagination.get("variables_template"),
            template_source="pagination.variables_template",
            overrides=_search_overrides(query, cursor, count, recent, pagination.get("variables_template")),
        )


def _search_overrides(
    query: str, cursor: str | None, count: int | None, recent: bool = False, template: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Tên trường đã xác nhận với một request BarcelonaSearchResultsRefetchableQuery thật bắt
    được: "after" kiểu Relay cho cursor (không phải "cursor") và "first" cho kích thước trang
    (không phải "count") - cả hai đều khác với thứ query tìm kiếm của Facebook dùng."""
    overrides: dict[str, Any] = {"query": query, "after": cursor}
    if count is not None:
        overrides["first"] = count
    if recent:
        # Biến "recent" của query (tab "Gần đây" trên web, có trong mẫu bắt được 2026-10-16). Giữ đúng kiểu giá trị mẫu
        # đang dùng (bool hay 0/1) - không có trong mẫu thì để nguyên, tìm kiếm thường.
        current = (template or {}).get("recent")
        if isinstance(current, bool):
            overrides["recent"] = True
        elif isinstance(current, int):
            overrides["recent"] = 1
    return overrides
