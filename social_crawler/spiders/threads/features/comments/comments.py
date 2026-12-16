"""
Spider reply Threads không bao giờ mở trình duyệt: GET /api/v1/text_feed/<post_id>/replies/
qua curl_cffi bằng cùng session cookie mà search vốn bootstrap
(ds_user_id/sessionid/csrftoken).

Query GraphQL mà một SPA đã đăng nhập thật bắn cho việc này (BarcelonaPostPageDirectQuery /
xdt_api__v1__text_feed__media_id__replies__connection) là một lớp bọc Relay quanh đường REST
đó. Phát lại chính doc GraphQL trả về direct_replies: null; một lần tải permalink nguội
bằng trình duyệt thậm chí không bao giờ bắn nó (route đăng xuất dùng /ajax/bz). Lệnh GET REST là
bề mặt thực sự trả về reply_threads + paging_tokens.downwards, giống comment Facebook dùng
phát lại GraphQL thay vì trang trực tiếp.

Khách (không cookie) bị 403 login_required - đã thử thực tế. Cookie session từ
`python -m social_crawler.spiders.threads.auth.bootstrap` là đủ; không cần cache query
comment riêng.

Chạy:
    scrapy crawl threads_comments -a post_id="3947461584399427661"

Truyền -a dedupe=false để tắt khử trùng giữa các lượt chạy (ví dụ để lấy lại reply đã thấy
ở lượt trước) - mặc định bật mỗi khi kết nối được Redis, và lặng lẽ quay về chỉ khử trùng
trong lượt chạy nếu không.
"""

from __future__ import annotations

import asyncio
from collections import deque
from typing import Any, ClassVar

import scrapy

from social_crawler.clients.kafka import RAW_COMMENTS_TOPIC, KafkaPublisher
from social_crawler.clients.redis import RedisCache, enable_dedupe_cache
from social_crawler.constants.threads import SEEN_COMMENTS_KEY
from social_crawler.core.logger import get_logger
from social_crawler.db.proxy_settings import SettingsUnavailable, get_proxy_settings
from social_crawler.spiders.common.comet_errors import RequestBudgetExceeded
from social_crawler.spiders.common.error_alerts import note_transient_error
from social_crawler.spiders.threads.auth.graphql_client import (
    CheckpointRequiredError,
    NetworkError,
    RateLimitedError,
    SessionExpiredError,
    ThreadsGraphQLClient,
)
from social_crawler.spiders.threads.features.comments.extract import (
    apply_feed_parent,
    extract_replies_from_text_feed,
    find_text_feed_page_info,
    replies_needing_expand,
)
from social_crawler.spiders.threads.items import ThreadsCommentItem

logger = get_logger(__name__)

# Feed gốc dùng max_pages của spider. Mỗi reply lồng mà ta mở rộng là một lượt duyệt
# text_feed/{reply_id}/replies/ riêng - bài thật có 200 reply trực tiếp vẫn chỉ lộ khoảng 66
# chuỗi cấp một đã xếp hạng trên feed gốc (count=100, không cursor); mở rộng các cha bị cắt
# bớt lấy lại được phần thiếu được inline, không phải phần còn lại bị loại khỏi xếp hạng.
# Trần lồng là trần an toàn (cùng ý tưởng với MAX_REPLY_PAGES của Facebook), không phải
# lượng kỳ vọng - nâng lên khi một chuỗi viral vẫn có reply_count khai báo >> số con đã thu.
MAX_NESTED_FEEDS = 200
MAX_NESTED_PAGES = 20


def _nested_limits() -> tuple[int, int]:
    """Đọc trần feed lồng / trang lồng từ proxy_settings (dashboard), fallback về hằng số mặc định nếu chưa có."""
    try:
        settings = get_proxy_settings()
    except SettingsUnavailable:
        return MAX_NESTED_FEEDS, MAX_NESTED_PAGES
    feeds = settings.get("threads_nested_feeds", MAX_NESTED_FEEDS)
    pages = settings.get("threads_nested_pages", MAX_NESTED_PAGES)
    return max(0, int(feeds)), max(1, int(pages))


class ThreadsCommentsSpider(scrapy.Spider):
    """Spider `threads_comments`: cào reply của một bài Threads qua REST `text_feed/<id>/replies` bằng cookie phiên
    của tài khoản (không mở trình duyệt), gửi lên Kafka `raw_comments`. Tham số `-a`: `post_id` (bắt buộc),
    `post_url`, `count` (mặc định 500), `max_pages` (80), `dedupe`."""

    name = "threads_comments"

    custom_settings: ClassVar[dict[str, Any]] = {"ROBOTSTXT_OBEY": False}

    def __init__(
        self,
        post_id: str | None = None,
        post_url: str | None = None,
        count: int = 500,
        max_pages: int = 80,
        dedupe: str = "true",
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.post_id = post_id
        self.post_url = post_url
        self.count = int(count)
        self.max_pages = int(max_pages)
        self.dedupe_enabled = str(dedupe).lower() not in ("false", "0", "no")
        self._cache: RedisCache | None = None
        self._kafka = KafkaPublisher()

    async def start(self):
        """Điểm vào async của Scrapy: dựng `ThreadsGraphQLClient`, phân trang reply của `post_id` tới
        `count`/`max_pages`, gửi reply mới lên Kafka. Phiên hết hạn hoặc bị giới hạn tốc độ thì log lỗi (kèm lệnh
        bootstrap) và kết thúc lượt."""
        if not self.post_id:
            logger.error(
                "missing_post_id",
                hint='scrapy crawl threads_comments -a post_id="<a post id>"',
            )
            return

        await self._kafka.start()

        if self.dedupe_enabled:
            self._cache = enable_dedupe_cache(logger)

        try:
            client = ThreadsGraphQLClient(redis_cache=self._cache)
        except SessionExpiredError as exc:
            logger.error(
                "session_expired",
                error=exc,
                hint='python -m social_crawler.spiders.threads.auth.bootstrap --query "test"',
            )
            return
        except RateLimitedError as exc:
            logger.error("rate_limited", telegram=True, error=exc)
            note_transient_error("threads", "rate_limited", self._cache)
            return
        except NetworkError as exc:
            logger.error(
                "network_error",
                telegram=True,
                error=exc,
                hint="check connectivity to the platform_proxies row for platform='threads' - "
                "this is a proxy/network problem, not a dead session, re-running bootstrap.py won't help.",
            )
            note_transient_error("threads", "network_error", self._cache)
            return

        client.enforce_hourly_cap = True
        max_nested_feeds, max_nested_pages = _nested_limits()

        total_count = 0
        root_pages = 0
        nested_feeds = 0
        child_counts: dict[str, int] = {}
        seen_this_run: set[str] = set()
        feeds: deque[tuple[str, str | None]] = deque([(self.post_id, None)])
        seen_feeds = {self.post_id}

        try:
            while feeds:
                feed_id, default_parent = feeds.popleft()
                is_root = feed_id == self.post_id
                max_pages = self.max_pages if is_root else max_nested_pages
                cursor: str | None = None
                page = 1
                if not is_root:
                    nested_feeds += 1
                    logger.info("nested_feed_started", feed_id=feed_id, parent_reply_id=default_parent)

                while True:
                    try:
                        response: dict[str, Any] = await asyncio.to_thread(
                            client.get_text_feed_replies, feed_id, self.count, cursor
                        )
                    except RequestBudgetExceeded as exc:
                        logger.info("request_budget_exhausted", error=exc, post_id=self.post_id, feed_id=feed_id)
                        return
                    except SessionExpiredError as exc:
                        logger.error(
                            "session_expired",
                            error=exc,
                            hint='python -m social_crawler.spiders.threads.auth.bootstrap --query "test"',
                        )
                        return
                    except CheckpointRequiredError as exc:
                        logger.error("checkpoint_required", error=exc)
                        return
                    except RateLimitedError as exc:
                        logger.error("rate_limited", telegram=True, error=exc)
                        note_transient_error("threads", "rate_limited", self._cache)
                        # Huỷ ở gốc: không trang nào thêm giúp được nếu không có ngân sách session còn sống. Lỗi nhẹ
                        # ở tầng lồng: tiếp tục duyệt các cha khác để một lần mở rộng bị bóp không vứt bỏ cả hàng
                        # đợi.
                        if is_root:
                            return
                        logger.warning("nested_feed_aborted_rate_limited", feed_id=feed_id)
                        break
                    except NetworkError as exc:
                        logger.error(
                            "network_error",
                            telegram=True,
                            error=exc,
                            hint="check connectivity to the platform_proxies row for platform='threads' - "
                            "this is a proxy/network problem, not a dead session, re-running bootstrap.py won't help.",
                        )
                        note_transient_error("threads", "network_error", self._cache)
                        if is_root:
                            return
                        logger.warning("nested_feed_aborted_network_error", feed_id=feed_id)
                        break

                    replies = apply_feed_parent(
                        extract_replies_from_text_feed(response),
                        feed_id=feed_id,
                        root_post_id=self.post_id,
                    )
                    new_count = 0
                    for reply in replies:
                        reply_id = reply.get("reply_id")
                        if not reply_id or reply_id in seen_this_run:
                            continue
                        seen_this_run.add(reply_id)
                        parent_id = reply.get("parent_reply_id")
                        if parent_id:
                            child_counts[parent_id] = child_counts.get(parent_id, 0) + 1
                        if self._cache and self._cache.sadd(SEEN_COMMENTS_KEY, reply_id) == 0:
                            continue
                        published = await self._kafka.publish(
                            topic=RAW_COMMENTS_TOPIC,
                            key=f"threads:{reply_id}",
                            value={"platform": "threads", "post_id": self.post_id, **reply},
                        )
                        if not published:
                            # Chưa tới Kafka: gỡ dấu "đã thấy" để lượt crawl sau thử lại, giống spider bài viết.
                            if self._cache:
                                self._cache.srem(SEEN_COMMENTS_KEY, reply_id)
                            continue
                        new_count += 1
                        total_count += 1
                        yield ThreadsCommentItem(post_id=self.post_id, **reply)

                    for expand_id in replies_needing_expand(replies, child_counts):
                        if expand_id in seen_feeds or nested_feeds + len(feeds) >= max_nested_feeds:
                            continue
                        seen_feeds.add(expand_id)
                        feeds.append((expand_id, expand_id))

                    page_info = find_text_feed_page_info(response)
                    logger.info(
                        "page_crawled",
                        page=page,
                        new_replies=new_count,
                        fetched=len(replies),
                        post_id=self.post_id,
                        feed_id=feed_id,
                        has_next_page=page_info.get("has_next_page"),
                        has_cursor=bool(page_info.get("end_cursor")),
                    )
                    if is_root:
                        root_pages = page
                    next_cursor = page_info.get("end_cursor")
                    if page >= max_pages or not page_info.get("has_next_page"):
                        break
                    if not next_cursor or next_cursor == cursor:
                        break
                    cursor = next_cursor
                    page += 1
        finally:
            await self._kafka.stop()

        logger.info(
            "crawl_finished",
            telegram=True,
            post_id=self.post_id,
            pages=root_pages,
            nested_feeds=nested_feeds,
            new_replies=total_count,
        )
