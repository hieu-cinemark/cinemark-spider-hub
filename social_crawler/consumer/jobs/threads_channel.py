"""Job đọc kênh Threads không đăng nhập (type="threads_channel", 13/11/2026), chạy ở worker riêng trong consumer/loop.py
(hàng đợi crawl_public_pages:threads), cùng kiểu đọc page Facebook không đăng nhập (jobs/public_page.py).

Tìm kiếm và bình luận Threads vẫn dùng tài khoản; job này không đụng tài khoản nào. cinemark-api (source_pages) nạp hàng
đợi khi nó vơi. Bài gửi lên raw_posts với source="page" như page_feed, nên ingest gắn phim theo nội dung.

Lối ra: mọi proxy nền tảng "public" không gán tài khoản, lần lượt theo vòng; không có thì đi thẳng IP máy.
Bị chặn (401/403/429/HTML) thì lối ra đó nghỉ threads_channel_cooldown_minutes (dashboard). Riêng proxy xoay vòng (ip_type =
'rotating', mỗi request một IP): 16/11/2026 Threads trả 401 cho một số IP của dải xoay - cùng kênh, lần này 401 lần sau đọc
được - nên bị chặn ngay trang đầu thì thử lại ROTATING_RETRIES lần (IP mới) trước khi cho cả lối ra nghỉ.
"""

from __future__ import annotations

import asyncio
import itertools
import time
from typing import Any

from social_crawler.clients.kafka import RAW_POSTS_TOPIC, KafkaPublisher
from social_crawler.clients.redis import RedisCache

# Cùng khoá "đã thấy" với spider tìm kiếm Threads: một bài đã gửi từ đường nào cũng không gửi lại trong TTL.
from social_crawler.constants.threads import SEEN_POSTS_KEY, SEEN_POSTS_TTL_SECONDS
from social_crawler.consumer.common import CrawlJobFailed, CrawlJobRetryable, logger
from social_crawler.consumer.process import cancel_requested
from social_crawler.db.proxies import list_public_page_proxies
from social_crawler.db.proxy_settings import get_setting
from social_crawler.runtime import lane_budget
from social_crawler.runtime.job_queue import JobQueue
from social_crawler.runtime.pool import build_proxy_url
from social_crawler.runtime.task_queue import is_platform_draining
from social_crawler.spiders.threads.public.channel import fetch_channel, handle_from_url

QUEUE_KEY = "crawl_public_pages:threads"
PROCESSING_KEY = "crawl_public_pages:threads:processing"
QUEUE = JobQueue(QUEUE_KEY, PROCESSING_KEY)
# 13/11/2026: số worker đọc từ proxy_settings (threads_channel_workers); MAX_WORKERS worker được tạo sẵn, worker ngoài số đang
# bật thì đứng chờ.
MAX_WORKERS = 16


def active_workers() -> int:
    return max(
        1, min(MAX_WORKERS, lane_budget.resolve(get_setting("threads_channel_workers"), get_setting("lanes_total")))
    )


def cfg_since_days() -> int:
    """Đọc giá trị cấu hình `since_days`."""
    return int(get_setting("threads_channel_since_days"))


def cfg_max_pages() -> int:
    """Đọc giá trị cấu hình `max_pages`."""
    return int(get_setting("threads_channel_max_pages"))


def cfg_request_interval() -> float:
    """Đọc giá trị cấu hình `request_interval`."""
    return float(get_setting("threads_channel_request_interval"))


def cfg_cooldown_minutes() -> int:
    """Đọc giá trị cấu hình `cooldown_minutes`."""
    return int(get_setting("threads_channel_cooldown_minutes"))


def cfg_rotating_retries() -> int:
    """Đọc giá trị cấu hình `rotating_retries`."""
    return int(get_setting("threads_channel_rotating_retries"))


COOLDOWN_KEY_TMPL = "threads:channel:cooldown:{exit}"
PROFILE_KEY_TMPL = "threads:channel_profile:{handle}"
PROFILE_TTL_SECONDS = 30 * 86400
# cinemark-api đọc để giãn lịch kênh không có bài mới (quiet_runs) và thu hẹp khoảng ngày lần sau.
LAST_KEY_TMPL = "threads_channel_last:{url}"
LAST_TTL_SECONDS = 14 * 86400
RUNNING_KEY_TMPL = "crawl_job:threads:threads_channel:{slot}"
RUNNING_TTL_SECONDS = 3 * 3600
BATCH_PUBLISH_TIMEOUT_SECONDS = 120

_rotation = itertools.count()


class ThreadsChannelExitUnavailable(RuntimeError):
    """Mọi lối ra đang nghỉ: để job nằm lại hàng đợi."""


def _exits() -> list[tuple[str, str | None, bool]]:
    """[(tên lối ra, proxy url hoặc None, xoay IP mỗi request)]: mọi proxy nền tảng "public" không gán tài khoản (dùng chung
    với đọc page Facebook); không có proxy nào thì đi thẳng IP máy (Threads chặn IP datacenter khi không đăng nhập - nên gán
    proxy)."""
    rows = list_public_page_proxies()
    return [(f"proxy{p['id']}", build_proxy_url(p), p.get("ip_type") == "rotating") for p in rows] or [
        ("direct", None, False)
    ]


def pick_exit(cache: RedisCache) -> tuple[str, str | None, bool] | None:
    """Chọn `exit`.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.

    Returns:
        Bộ giá trị kết quả hoặc `None` khi không tạo được kết quả.
    """
    exits = _exits()
    if not exits:
        return None
    start = next(_rotation)
    for i in range(len(exits)):
        name, url, rotating = exits[(start + i) % len(exits)]
        if not cache.get(COOLDOWN_KEY_TMPL.format(exit=name)):
            return name, url, rotating
    return None


async def _publish(
    cache: RedisCache, kafka: KafkaPublisher, request: dict[str, Any], posts: list[dict[str, Any]]
) -> int:
    delivered = 0
    for post in posts:
        post_id = str(post["post_id"])
        seen_key = f"{SEEN_POSTS_KEY}:{post_id}"
        if not cache.add_if_new(seen_key, SEEN_POSTS_TTL_SECONDS):
            continue
        try:
            sent = await kafka.publish(
                topic=RAW_POSTS_TOPIC,
                key=f"threads:{post_id}",
                value={
                    "platform": "threads",
                    "keyword_id": request.get("keyword_id"),
                    "source": "page",
                    "source_page": request["page_url"],
                    **post,
                },
            )
        except Exception:
            cache.delete(seen_key)
            raise
        if sent:
            delivered += 1
        else:
            cache.delete(seen_key)
            raise CrawlJobRetryable(f"threads channel post not delivered: {request['page_url']}")
    return delivered


async def run_threads_channel(request: dict[str, Any], *, slot: int = 0) -> None:
    """Đọc bài của một kênh Threads không đăng nhập và gửi lên `raw_posts` (request loại `threads_channel`). Chọn một
    lối ra (proxy `public` hoặc IP máy), lật tab Threads từng trang tới khi gặp bài cũ hơn `since_days`, hết bài
    hoặc đủ `max_pages`; mỗi lô bài mới gửi qua `_publish`. Lối ra bị chặn ngay trang đầu thì thử lại với IP mới
    (proxy xoay) rồi mới cho lối ra đó nghỉ; không còn lối ra nào thì để job nằm lại hàng đợi
    (`ThreadsChannelExitUnavailable`). Kết quả lượt này ghi vào Redis (`LAST_KEY_TMPL`) để cinemark-api giãn lịch
    những kênh không có bài mới.

    Args:
        request: Yêu cầu cần xử lý.
        slot: Vị trí của tác vụ trong nhóm worker (mặc định `0`).
    """
    url = request.get("page_url") or ""
    handle = handle_from_url(url)
    if not handle:
        raise CrawlJobFailed(f"threads_channel request has no valid handle: {url!r}")
    try:
        since_days = int(request.get("since_days", cfg_since_days()))
        max_pages = int(request.get("max_pages", cfg_max_pages()))
        if since_days <= 0 or max_pages < 0:
            raise ValueError
    except TypeError, ValueError:
        raise CrawlJobFailed("threads_channel requires since_days > 0 and max_pages >= 0") from None
    cache = RedisCache()
    run_id = request.get("run_id")
    running_key = RUNNING_KEY_TMPL.format(slot=slot)
    cache.set(
        running_key,
        {"run_id": run_id, "type": "threads_channel", "keyword": url, "started_at": int(time.time())},
        ttl_seconds=RUNNING_TTL_SECONDS,
    )
    loop = asyncio.get_running_loop()
    kafka = KafkaPublisher()
    await kafka.start()
    new_posts = 0

    def on_batch(posts: list[dict[str, Any]]) -> bool:
        nonlocal new_posts
        try:
            new_posts += asyncio.run_coroutine_threadsafe(_publish(cache, kafka, request, posts), loop).result(
                BATCH_PUBLISH_TIMEOUT_SECONDS
            )
        except Exception as exc:  # noqa: BLE001 - dừng job, lượt sau đọc lại
            logger.warning("threads_channel_publish_failed", page_url=url, error=exc)
            return False
        return True

    exit_name = ""
    result = None
    try:
        for _ in range(3):
            chosen = await asyncio.to_thread(pick_exit, cache)
            if chosen is None:
                raise ThreadsChannelExitUnavailable("no Threads channel exit available")
            exit_name, proxy_url, rotating = chosen
            for attempt in range(1 + (cfg_rotating_retries() if rotating else 0)):
                result = await asyncio.to_thread(
                    fetch_channel,
                    handle,
                    proxy_url,
                    since_ts=int(time.time()) - since_days * 86400,
                    max_pages=max_pages,
                    request_interval=cfg_request_interval(),
                    on_batch=on_batch,
                    should_stop=lambda: is_platform_draining("threads") or cancel_requested(run_id=run_id),
                )
                # Proxy xoay: bị chặn ngay trang đầu thường chỉ là IP xấu của lượt này - gọi lại là ra IP khác.
                if not (rotating and result.status == "blocked" and not result.pages):
                    break
                logger.info("threads_channel_rotating_retry", exit=exit_name, attempt=attempt + 1, error=result.error)
            if not (result.status == "blocked" and not result.pages):
                break
            cache.set(COOLDOWN_KEY_TMPL.format(exit=exit_name), 1, ttl_seconds=cfg_cooldown_minutes() * 60)
            logger.warning("threads_channel_exit_blocked", exit=exit_name, error=result.error, telegram=True)
    finally:
        await kafka.stop()
        cache.delete(running_key)

    assert result is not None
    if result.profile:
        cache.set(PROFILE_KEY_TMPL.format(handle=handle), result.profile, ttl_seconds=PROFILE_TTL_SECONDS)
    cache.set(
        LAST_KEY_TMPL.format(url=url),
        {
            "at": int(time.time()),
            "new": new_posts,
            "status": result.status,
            "stop_reason": result.stop_reason,
            "user_id": result.user_id,
        },
        ttl_seconds=LAST_TTL_SECONDS,
    )
    logger.info(
        "threads_channel_done",
        page_url=url,
        exit=exit_name,
        status=result.status,
        error=result.error,
        pages=result.pages,
        posts_in_window=result.posts,
        new_posts=new_posts,
        stop_reason=result.stop_reason,
        followers=result.followers,
    )
    if result.status == "blocked":
        if result.pages:
            cache.set(COOLDOWN_KEY_TMPL.format(exit=exit_name), 1, ttl_seconds=cfg_cooldown_minutes() * 60)
            logger.warning("threads_channel_exit_blocked", exit=exit_name, error=result.error, telegram=True)
        else:
            raise ThreadsChannelExitUnavailable(result.error or "blocked")
    elif result.status == "not_found":
        raise CrawlJobFailed(f"Threads channel not found: @{handle}")
    elif result.status == "error" and not result.pages:
        raise CrawlJobFailed(result.error or "threads channel error")
    if result.stop_reason == "batch_failed":
        raise CrawlJobRetryable(f"threads channel posts not delivered: {url}")
