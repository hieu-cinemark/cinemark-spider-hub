"""
Cào theo nguồn: bảng tin bài của một Page/Profile Facebook (fanpage phim, nhà phát hành, trang review) - khôi phục 22/12/2026.

Tìm kiếm chỉ trả một phần bài và kéo về nhiều rác; bài trên trang chính chủ của phim gần như luôn liên quan. Gọi query bảng tin
ProfileCometTimelineFeedRefetchQuery (công thức lưu ở Redis facebook:page_feed_query:{account}) với id của trang cần cào - cùng phiên
đăng nhập, bóp nhịp, hạn mức request và bộ trích bài với tìm kiếm (extract_response đọc được node Story của bảng tin). Mới nhất
trước; dừng khi hết trang, chạm max_pages, gặp bài cũ hơn since_days, hoặc nhiều trang liền không có bài mới (đã cào lần trước).

Bài publish lên raw_posts kèm "source": "page" và "source_page" - ingest của cinemark-api coi bài từ trang nguồn của phim là liên
quan (không cần khớp từ khoá). Không còn cào tab Reels (đã bỏ 17/11/2026, không khôi phục).

Job này chỉ chạy trên Mac (FACEBOOK_PAGE_FEED_LOCAL=1, xem consumer/dispatch.py).

Chạy thử (chỉ ghi log từng bài, không gửi Kafka):
    scrapy crawl facebook_page_feed -a page_url="https://www.facebook.com/traibuonnguoi.movie.vn" -a dry_run=true -a max_pages=2
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import AsyncIterator
from typing import Any, ClassVar

import scrapy

from social_crawler.clients.kafka import RAW_POSTS_TOPIC, KafkaPublisher
from social_crawler.clients.redis import RedisCache, enable_dedupe_cache
from social_crawler.constants.facebook import SEEN_POSTS_KEY, SEEN_POSTS_TTL_SECONDS
from social_crawler.core.logger import get_logger
from social_crawler.spiders.common.comet_errors import GraphQLResponseError, GraphQLSchemaError
from social_crawler.spiders.common.comet_spider import COMET_SPIDER_ERRORS, CometSpiderMixin
from social_crawler.spiders.common.post_log import log_crawled_post
from social_crawler.spiders.facebook.auth.graphql_client import FacebookGraphQLClient, find_page_info
from social_crawler.spiders.facebook.features.search.extract import extract_response
from social_crawler.spiders.facebook.items import FacebookPostItem

logger = get_logger(__name__)

# Trang liền không có bài mới (đã cào lần trước) thì dừng - bảng tin mới nhất trước nên phần sau đã có. Trang chung (không gắn phim)
# dừng ngay ở trang đầu không có bài mới, trang của phim chừa thêm một trang (bài ghim đầu bảng tin có thể đẩy bài mới sang trang 2).
MAX_PAGES_WITHOUT_NEW = 2
MAX_PAGES_WITHOUT_NEW_SHARED = 1

# Lọc bài theo ngày phía Facebook (graphql_client.page_feed after_ts): chỉ xin bài tạo sau lần cào xong gần nhất của trang (lùi
# PAGE_FEED_OVERLAP_HOURS phòng bài đăng trễ / lệch giờ), không sớm hơn since_days. Trang không có bài mới tốn đúng 1 request; bài
# ghim không còn chen vào. 0 = tắt (lật bảng tin như cũ).
TIME_FILTER_ENABLED = os.getenv("FB_PAGE_FEED_TIME_FILTER", "1") not in ("0", "false", "False", "")
PAGE_FEED_OVERLAP_HOURS = float(os.getenv("FB_PAGE_FEED_OVERLAP_HOURS", "6"))
LAST_CRAWL_KEY_TMPL = "facebook:page_feed_last:{page_id}"
LAST_CRAWL_TTL_SECONDS = 30 * 86400


class FacebookPageFeedSpider(CometSpiderMixin, scrapy.Spider):
    """Spider `facebook_page_feed`: cào bảng tin bài của một Page/Profile Facebook, đọc mới nhất trước, dừng khi gặp bài đã có,
    cũ hơn `since_days` hoặc hết `max_pages`; gửi lên Kafka `raw_posts` với source="page". Tham số `-a`: `page_url` hoặc
    `page_id`, `keyword_id`, `max_pages`, `since_days`, `dedupe`, `dry_run` (chỉ ghi log, không gửi), `account`."""

    name = "facebook_page_feed"
    PLATFORM = "facebook"
    TRANSIENT_EXIT_CODE = 1

    custom_settings: ClassVar[dict[str, Any]] = {"ROBOTSTXT_OBEY": False}

    def __init__(
        self,
        page_url: str = "",
        page_id: str | None = None,
        keyword_id: str | None = None,
        max_pages: int = 50,
        since_days: float = 60,
        dedupe: str = "true",
        dry_run: str = "false",
        account: str | None = None,
        *args,
        **kwargs,
    ):
        """Khởi tạo `FacebookPageFeedSpider`."""
        super().__init__(*args, **kwargs)
        self.page_url = page_url.strip()
        self.account = (account or "").strip() or None
        self.page_id = (page_id or "").strip() or None
        self.keyword_id = keyword_id
        self.max_pages = int(max_pages)
        self.since_ts = time.time() - float(since_days) * 86400
        self.dedupe_enabled = str(dedupe).lower() not in ("false", "0", "no")
        self.dry_run = str(dry_run).lower() in ("true", "1", "yes")
        self._cache: RedisCache | None = None
        self._kafka = KafkaPublisher()
        self._post_count = 0
        # Trang chung (keyword_id rỗng - ingest tự tìm phim theo nội dung) dừng sớm hơn trang của phim.
        self.shared_page = not keyword_id

    def _bootstrap_hint(self) -> str:
        """Lệnh dựng lại công thức bảng tin (không mở trình duyệt)."""
        return "python -m social_crawler.spiders.facebook.auth.sdk_fallback --account <account> --feature page_feed"

    async def start(self):
        """Điểm vào async của Scrapy: tìm `page_id` từ URL nếu chưa có, phân trang bảng tin tới các điều kiện dừng, gửi bài mới
        lên Kafka (bỏ qua khi `dry_run`)."""
        if not self.page_url and not self.page_id:
            logger.error(
                "missing_page",
                hint='scrapy crawl facebook_page_feed -a page_url="https://www.facebook.com/<page>"',
            )
            return

        if not self.dry_run:
            await self._kafka.start()

        if self.dedupe_enabled and not self.dry_run:
            self._cache = enable_dedupe_cache(logger)

        try:
            client = FacebookGraphQLClient(redis_cache=self._cache, account=self.account)

            if not self.page_id:
                self.page_id = await asyncio.to_thread(client.resolve_page_id, self.page_url)
                logger.info("page_id_resolved", page_url=self.page_url, page_id=self.page_id)

                if not self.page_id:
                    logger.error(
                        "page_id_not_found",
                        telegram=True,
                        page_url=self.page_url,
                        hint="pass -a page_id=<numeric id>",
                    )
                    return

            async for item in self._crawl(client):
                yield item
        except COMET_SPIDER_ERRORS as exc:
            # Hết hạn mức request trong ngày thì dừng gọn (bài đã lấy vẫn giữ); các lỗi khác thoát mã lỗi.
            self._handle_comet_error(exc, log=logger, cache=self._cache)
            return
        finally:
            if not self.dry_run:
                await self._kafka.stop()

        if self._cache and not self.dry_run and self.page_url:
            # cinemark-api (source_pages._update_quiet_runs) giãn lịch cào trang không có bài mới.
            self._cache.set(
                f"page_feed_last:{self.page_url}",
                # page_id: cinemark-api lưu lại vào source_pages để lần sau không tốn request dò id của trang.
                {"new": self._post_count, "at": int(time.time()), "page_id": self.page_id},
                ttl_seconds=14 * 86400,
            )

        logger.info(
            "crawl_finished",
            posts=self._post_count,
            page_url=self.page_url,
            page_id=self.page_id,
            dry_run=self.dry_run,
        )

    def _after_ts(self, client: FacebookGraphQLClient) -> float | None:
        """Mốc afterTime cho lượt này, None = không lọc (tắt, query không hỗ trợ, hoặc chạy thử).

        Args:
            client: Client thực hiện yêu cầu.
        """
        if not TIME_FILTER_ENABLED or self.dry_run or not client.page_feed_supports_time_filter():
            return None

        last = self._cache.get(LAST_CRAWL_KEY_TMPL.format(page_id=self.page_id)) if self._cache else None
        if isinstance(last, (int, float)):
            return max(self.since_ts, float(last) - PAGE_FEED_OVERLAP_HOURS * 3600)

        return self.since_ts

    async def _crawl(self, client: FacebookGraphQLClient) -> AsyncIterator[FacebookPostItem]:
        """Phân trang bảng tin của trang, gửi bài mới lên Kafka và yield item.

        Args:
            client: Client thực hiện yêu cầu.
        """
        cursor: str | None = None
        without_new = 0
        started_at = time.time()
        after_ts = await asyncio.to_thread(self._after_ts, client)

        if after_ts is not None:
            logger.info(
                "page_feed_time_filter",
                page_id=self.page_id,
                after_hours=round((started_at - after_ts) / 3600, 1),
            )

        for page in range(1, self.max_pages + 1):
            try:
                response = await asyncio.to_thread(client.page_feed, self.page_id, cursor, after_ts)
            except (GraphQLSchemaError, GraphQLResponseError) as exc:
                if after_ts is None or page != 1:
                    raise

                # Facebook không nhận biến lọc ngày (đổi schema): lật bảng tin như cũ cho lượt này (thử lại đúng một lần, không lọc).
                logger.warning("page_feed_time_filter_rejected", error=exc)
                after_ts = None
                response = await asyncio.to_thread(client.page_feed, self.page_id, cursor)

            posts, _ = extract_response(response)
            new_posts = 0
            too_old = 0

            for post in posts:
                post_id = post.get("post_id")
                if not post_id:
                    continue

                if (post.get("timestamp") or 0) and post["timestamp"] < self.since_ts:
                    too_old += 1
                    continue

                if self.dry_run:
                    logger.info(
                        "page_feed_dry_run_post",
                        post_id=post_id,
                        author=post.get("author_name"),
                        reactions=post.get("reactions_count"),
                        comments=post.get("comments_count"),
                        shares=post.get("shares_count"),
                        text=(post.get("message") or "").replace("\n", " ")[:100],
                    )
                    new_posts += 1
                    self._post_count += 1
                    continue

                if self._cache and not self._cache.add_if_new(f"{SEEN_POSTS_KEY}:{post_id}", SEEN_POSTS_TTL_SECONDS):
                    continue

                published = await self._kafka.publish(
                    topic=RAW_POSTS_TOPIC,
                    key=f"facebook:{post_id}",
                    value={
                        "platform": "facebook",
                        "keyword_id": self.keyword_id,
                        "source": "page",
                        "source_page": self.page_url or self.page_id,
                        **post,
                    },
                )

                if not published:
                    # Chưa tới Kafka: bỏ dấu "đã thấy" để lượt sau thử lại.
                    if self._cache:
                        self._cache.delete(f"{SEEN_POSTS_KEY}:{post_id}")
                    continue

                new_posts += 1
                self._post_count += 1
                log_crawled_post(
                    logger,
                    platform="facebook",
                    post_id=post_id,
                    text=post.get("message"),
                    author=post.get("author_name"),
                    url=post.get("url"),
                    likes=post.get("reactions_count"),
                    comments=post.get("comments_count"),
                    shares=post.get("shares_count"),
                )
                yield FacebookPostItem(query=self.page_url, **post)

            if new_posts:
                without_new = 0
            else:
                without_new += 1

            page_info = find_page_info(response)
            logger.info("page_crawled", page=page, fetched=len(posts), new_posts=new_posts, too_old=too_old)

            if posts and too_old == len(posts):
                # Cả trang cũ hơn since_days - phần sau còn cũ hơn.
                break

            if self.shared_page:
                limit_without_new = MAX_PAGES_WITHOUT_NEW_SHARED
            else:
                limit_without_new = MAX_PAGES_WITHOUT_NEW
            if without_new >= limit_without_new:
                break

            if not page_info or not page_info.get("has_next_page") or not page_info.get("end_cursor"):
                break

            cursor = page_info["end_cursor"]

        # Chỉ ghi mốc khi lượt chạy tới đây (lỗi giữa chừng đã raise trước) - lượt sau xin bài từ mốc này.
        if self._cache and not self.dry_run:
            self._cache.set(
                LAST_CRAWL_KEY_TMPL.format(page_id=self.page_id),
                started_at,
                ttl_seconds=LAST_CRAWL_TTL_SECONDS,
            )
