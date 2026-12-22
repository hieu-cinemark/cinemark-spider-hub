"""Job cào bảng tin một Page Facebook bằng tài khoản (type="page_feed", khôi phục 22/12/2026). Chỉ chạy trên Mac."""

from __future__ import annotations

import asyncio
import time
from typing import Any

from social_crawler.clients.redis import RedisCache
from social_crawler.constants.facebook import (
    ACTIVE_ACCOUNT_REDIS_KEY,
    DEFAULT_ACCOUNT_KEY,
    PAGE_FEED_REDIS_KEY_TMPL,
)
from social_crawler.consumer.common import (
    CRAWL_JOB_CANCEL_KEY_TMPL,
    FACEBOOK_PAGE_FEED_SPIDER,
    SCRAPY_BIN,
    CrawlJobFailed,
    CrawlJobSkipped,
    crawl_job_key,
    logger,
    page_feed_local_enabled,
    raise_for_returncode,
)
from social_crawler.consumer.process import run_subprocess, stopped_for
from social_crawler.consumer.sessions import _ensure_facebook_recipe, ensure_facebook_session
from social_crawler.runtime import lanes


async def run_page_feed_spider(request: dict[str, Any], *, bypass_drain: bool = False) -> None:
    """Xử lý type="page_feed" (chỉ Facebook) - cào theo nguồn: bảng tin bài của một Page/Profile (spider facebook_page_feed).

    Cần phiên Facebook của tài khoản đang dùng và công thức bảng tin (facebook:page_feed_query:<tài khoản>); thiếu công thức thì
    dựng qua HTTP từ mẫu của thư viện (không mở trình duyệt). Chỉ chạy khi máy này đặt FACEBOOK_PAGE_FEED_LOCAL=1 - dispatch đã
    chuyển job sang crawl_local:facebook cho máy không có cờ, đây là lớp chặn cuối.

    Args:
        request: Yêu cầu cần xử lý (page_url, page_id, keyword_id, max_pages, since_days, dedupe).
        bypass_drain: True khi job là lần kích hoạt có chủ đích, bỏ qua tín hiệu drain của cả nền tảng.
    """
    if not page_feed_local_enabled():
        # Không được tới đây: dispatch chuyển job sang hàng đợi của Mac. Báo bỏ qua thay vì cào trên máy không được phép.
        raise CrawlJobSkipped("page_feed only runs where FACEBOOK_PAGE_FEED_LOCAL=1")

    platform = request.get("platform") or "facebook"
    if platform != "facebook":
        raise CrawlJobFailed(f"page_feed only supported on facebook, got {platform}")

    page_url = str(request.get("page_url") or "").strip()
    page_id = str(request.get("page_id") or "").strip()
    if not page_url and not page_id:
        raise CrawlJobFailed("page_feed request missing page_url/page_id")

    run_id = request.get("run_id")
    cache = RedisCache()
    job_key = crawl_job_key(platform)
    if run_id:
        cache.set(
            job_key,
            {
                "run_id": run_id,
                "type": "page_feed",
                "keyword": page_url or page_id,
                "started_at": int(time.time()),
            },
        )

    def _cleanup() -> None:
        if run_id:
            cache.delete(job_key)
            cache.delete(CRAWL_JOB_CANCEL_KEY_TMPL.format(run_id=run_id))

    if stopped_for(run_id=run_id, platform=platform, bypass_drain=bypass_drain):
        _cleanup()
        raise CrawlJobSkipped("page_feed cancelled before start")

    returncode: int | None = None
    try:
        # Chạy theo làn (runtime/lanes.py): đúng tài khoản của làn; không có làn thì dùng con trỏ active chung.
        lane_account = None
        if lanes.current_lane() is not None:
            lane_account = await asyncio.to_thread(lanes.account_for_job)
            if lane_account is None:
                raise CrawlJobSkipped("no facebook account free for this lane")

        if not await ensure_facebook_session(
            lane_account,
            run_id=run_id,
            platform=platform,
            honor_platform_cancel=not bypass_drain,
        ):
            raise CrawlJobFailed("facebook session refresh failed before page_feed crawl")

        account = lane_account or cache.get(ACTIVE_ACCOUNT_REDIS_KEY) or DEFAULT_ACCOUNT_KEY
        has_recipe = cache.get(PAGE_FEED_REDIS_KEY_TMPL.format(account=account)) is not None
        if not has_recipe and not await asyncio.to_thread(_ensure_facebook_recipe, account, "page_feed"):
            raise CrawlJobFailed("Facebook page-feed query unavailable after HTTP discovery")

        args = [SCRAPY_BIN, "crawl", FACEBOOK_PAGE_FEED_SPIDER]
        # dedupe=false: job cào lại bài booking đang theo dõi - bài đã thấy vẫn phải gửi lại để cập nhật số.
        for key in ("page_url", "page_id", "keyword_id", "max_pages", "since_days", "dedupe"):
            if request.get(key):
                args += ["-a", f"{key}={request[key]}"]
        if lane_account:
            args += ["-a", f"account={lane_account}"]

        logger.info("page_feed_started", page_url=page_url, page_id=page_id, run_id=run_id)
        returncode = await run_subprocess(
            args,
            run_id=run_id,
            platform=platform,
            honor_platform_cancel=not bypass_drain,
        )
    finally:
        _cleanup()

    if returncode is None:
        raise CrawlJobSkipped("page_feed cancelled")

    raise_for_returncode(returncode, f"facebook page_feed {page_url or page_id}")
    logger.info("page_feed_finished", page_url=page_url, page_id=page_id)
