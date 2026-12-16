"""Base xử lý lỗi dùng chung cho các spider Comet (Facebook / Threads).

Gom về một chỗ các nhánh bắt lỗi phiên hết hạn, checkpoint, rate limit, lỗi mạng,
hết ngân sách request và lỗi GraphQL để mọi nền tảng xử lý nhất quán thay vì lặp lại
ở từng spider.
"""

from __future__ import annotations

import sys
from typing import Any

from social_crawler.runtime import pool
from social_crawler.spiders.common.comet_errors import (
    CheckpointRequiredError,
    GraphQLDocumentError,
    GraphQLResponseError,
    GraphQLSchemaError,
    NetworkError,
    RateLimitedError,
    RequestBudgetExceeded,
    SessionExpiredError,
)
from social_crawler.spiders.common.error_alerts import note_transient_error

COMET_SPIDER_ERRORS = (
    RequestBudgetExceeded,
    SessionExpiredError,
    CheckpointRequiredError,
    RateLimitedError,
    GraphQLDocumentError,
    GraphQLSchemaError,
    GraphQLResponseError,
    NetworkError,
)


def handle_comet_error(
    exc: Exception,
    *,
    platform: str,
    bootstrap_hint: str,
    log: Any,
    cache: Any,
    exit_on_error: bool = True,
    transient_exit_code: int = 1,
) -> None:
    """Xử lý đồng nhất mọi lỗi Comet theo nền tảng:
    - `RequestBudgetExceeded`: log info, không thoát mã lỗi.
    - `NetworkError`: log `telegram=True`, ghi `note_transient_error` và gọi `pool.abort_spider_for_network_error` (nếu `exit_on_error=True`).
    - `GraphQLDocumentError` / `GraphQLSchemaError` / `GraphQLResponseError`: log `telegram=True` và thoát mã `1`.
    - `SessionExpiredError` / `CheckpointRequiredError` / `RateLimitedError`: log lỗi, ghi `note_transient_error` (khi rate limit) và thoát theo `transient_exit_code`.
    """
    if isinstance(exc, RequestBudgetExceeded):
        log.info("request_budget_exhausted", error=exc)
        return

    if isinstance(exc, NetworkError):
        log.error(
            "network_error",
            telegram=True,
            error=exc,
            hint=f"Kiểm tra kết nối tới dòng platform_proxies của nền tảng '{platform}' - "
            "đây là lỗi proxy/mạng, không phải phiên hết hạn, chạy lại bootstrap.py sẽ không giúp ích.",
        )
        note_transient_error(platform, "network_error", cache)
        if exit_on_error:
            pool.abort_spider_for_network_error(exc)
        return

    if isinstance(exc, (GraphQLDocumentError, GraphQLSchemaError, GraphQLResponseError)):
        if platform == "threads":
            log.error("threads_graphql_error", telegram=True, error=exc, hint=bootstrap_hint)
        else:
            log.error("graphql_error_unclassified", telegram=True, error=exc, hint=bootstrap_hint)
        if exit_on_error:
            sys.exit(1)
        return

    if isinstance(exc, RateLimitedError):
        log.error("rate_limited", telegram=True, error=exc)
        note_transient_error(platform, "rate_limited", cache)
    elif isinstance(exc, CheckpointRequiredError):
        log.error("checkpoint_required", error=exc)
    elif isinstance(exc, SessionExpiredError):
        log.error("session_expired", error=exc, hint=bootstrap_hint)
    else:
        raise exc

    if exit_on_error:
        sys.exit(transient_exit_code)


class CometSpiderMixin:
    """Mixin kế thừa cho spider Scrapy trên nền tảng Comet (`facebook` / `threads`)."""

    PLATFORM: str = ""
    TRANSIENT_EXIT_CODE: int = 1

    def _bootstrap_hint(self) -> str:
        query = getattr(self, "query", None)
        if query:
            return f'python -m social_crawler.spiders.{self.PLATFORM}.auth.bootstrap --query "{query}"'
        return f'python -m social_crawler.spiders.{self.PLATFORM}.auth.bootstrap --query "test"'

    def _handle_comet_error(
        self,
        exc: Exception,
        *,
        log: Any,
        cache: Any,
        exit_on_error: bool = True,
    ) -> None:
        """Xử lý `comet_error`."""
        handle_comet_error(
            exc,
            platform=self.PLATFORM,
            bootstrap_hint=self._bootstrap_hint(),
            log=log,
            cache=cache,
            exit_on_error=exit_on_error,
            transient_exit_code=self.TRANSIENT_EXIT_CODE,
        )
