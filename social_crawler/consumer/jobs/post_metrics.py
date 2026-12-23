"""Job cập nhật like/comment/share bài Facebook theo link, KHÔNG đăng nhập (type="post_metrics", 25/10/2026).

cinemark-api (services/tracked_posts.py) gửi danh sách bài đã có trong D1: {external_id, url, page_url}. Mỗi bài một
request GET trang bài (spiders/facebook/features/post_metrics) qua proxy không chở tài khoản Facebook/Threads nào, rồi
publish message "kind": "metrics" (post_id + reactions_count/comments_count/shares_count) lên raw_posts - ingest chỉ cập
nhật số của bài đã có. Không giữ tài khoản nào nên đi hàng đợi rảnh crawl_idle:facebook (consumer/loop.py): chạy
khi vòng lặp không có việc khác hoặc trong giờ yên lặng Meta.

Proxy bị chặn (redirect login / trang không có số / lỗi HTTP) fb_logged_out_block_strikes lần liền thì nghỉ
fb_logged_out_cooldown_minutes phút (cài đặt trên dashboard; khoá Redis riêng, không đụng cooldown chung của platform_proxies - TikTok
vẫn dùng proxy đó bình thường). Bài không lấy được số (bị chặn, hết proxy) đợi lượt sau - cinemark-api xếp lại mỗi ngày; đường page_feed
có tài khoản đã bỏ 17/11/2026.
"""

from __future__ import annotations

import asyncio
import random
import time
from typing import Any

from social_crawler.clients.kafka import RAW_POSTS_TOPIC, KafkaPublisher
from social_crawler.clients.redis import RedisCache
from social_crawler.consumer.common import (
    CRAWL_JOB_CANCEL_KEY_TMPL,
    CrawlJobFailed,
    CrawlJobSkipped,
    crawl_job_key,
    logger,
)
from social_crawler.consumer.process import stopped_for
from social_crawler.db.knobs import knob
from social_crawler.db.proxies import ProxyRow, list_proxies_without_meta_accounts
from social_crawler.runtime.exit_pool import Exit, ExitPool, proxy_exit
from social_crawler.spiders.facebook.features.post_metrics.post_metrics import (
    BLOCKED_STATUSES,
    FetchResult,
    fetch_post_metrics,
)

# Trống = mọi proxy không chở tài khoản Meta (list_proxies_without_meta_accounts); "10,11" = chỉ các id đó (vẫn lọc Meta).


# Khoá cooldown giữ nguyên tên cũ; khoá đếm lần chặn là mới (trước đây đếm trong bộ nhớ từng job, nay lưu Redis nên đếm xuyên job).
PROXY_COOLDOWN_KEY_TMPL = "fb_logged_out:proxy_cooldown:{key}"
PROXY_STRIKES_KEY_TMPL = "fb_logged_out:proxy_strikes:{key}"


def _usable_proxies() -> list[ProxyRow]:
    proxies = list_proxies_without_meta_accounts()
    ids = knob("fb_logged_out_proxy_ids")
    return [p for p in proxies if p["id"] in ids] if ids else proxies


def _list_exits() -> list[Exit]:
    return [proxy_exit(p) for p in _usable_proxies()]


_pool = ExitPool(
    "post_metrics",
    _list_exits,
    strikes=lambda: knob("fb_logged_out_block_strikes"),
    cooldown_seconds=lambda: knob("fb_logged_out_cooldown_minutes") * 60,
    cooldown_key=PROXY_COOLDOWN_KEY_TMPL,
    strikes_key=PROXY_STRIKES_KEY_TMPL,
)


def _metrics_message(post: dict[str, Any], result: FetchResult) -> dict[str, Any]:
    message: dict[str, Any] = {
        "platform": "facebook",
        "kind": "metrics",
        "source": "logged_out",
        "post_id": post["external_id"],
        "url": post["url"],
        "reactions_count": result.metrics["like"],
    }
    if result.metrics.get("comment") is not None:
        message["comments_count"] = result.metrics["comment"]
    if result.metrics.get("share") is not None:
        message["shares_count"] = result.metrics["share"]
    return message


def _report(cache: RedisCache, exit_: Exit, result: FetchResult, exits: list[Exit]) -> None:
    """Ghi kết quả một lần đọc: bị chặn đủ ngưỡng thì proxy nghỉ và ghi log."""
    started = _pool.report(
        cache,
        exit_,
        blocked=result.status in BLOCKED_STATUSES,
        status={"status": result.status, "http_status": result.http_status, "at": int(time.time())},
    )
    if not started:
        return
    logger.warning(
        "post_metrics_proxy_blocked",
        proxy_id=exit_.proxy["id"],
        status=result.status,
        http_status=result.http_status,
        cooldown_minutes=knob("fb_logged_out_cooldown_minutes"),
        proxies_left=len(_pool.available(cache, exits)),
    )


async def run_post_metrics(request: dict[str, Any], *, bypass_drain: bool = False) -> None:
    """Job cập nhật số liệu (like/comment/share) của một lô bài Facebook đã có, không cần tài khoản đăng nhập."""
    platform = request.get("platform") or "facebook"
    if platform != "facebook":
        raise CrawlJobFailed(f"post_metrics only supported on facebook, got {platform}")
    posts = [p for p in request.get("posts") or [] if p.get("external_id") and p.get("url")]
    run_id = request.get("run_id")
    cache = RedisCache()
    job_key = crawl_job_key(platform)
    if run_id:
        cache.set(
            job_key,
            {"run_id": run_id, "type": "post_metrics", "keyword": f"{len(posts)} bài", "started_at": int(time.time())},
        )
    stats: dict[str, int] = {"posts": len(posts), "ok": 0, "unavailable": 0, "blocked": 0, "unsent": 0}
    try:
        if stopped_for(run_id=run_id, platform=platform, bypass_drain=bypass_drain):
            raise CrawlJobSkipped("post_metrics cancelled before start")
        exits = await asyncio.to_thread(_pool.exits)
        if not _pool.available(cache, exits):
            logger.warning("post_metrics_no_proxy", posts=len(posts))
        else:
            publisher = KafkaPublisher()
            await publisher.start()
            try:
                for index, post in enumerate(posts):
                    if stopped_for(run_id=run_id, platform=platform, bypass_drain=bypass_drain):
                        raise CrawlJobSkipped("post_metrics cancelled")
                    exit_ = _pool.pick(cache, exits=exits, start=index)
                    if exit_ is None:
                        # Mọi proxy đều đang nghỉ: phần còn lại đợi lượt sau (cinemark-api xếp lại mỗi ngày).
                        logger.warning("post_metrics_all_proxies_blocked", remaining=len(posts) - index)
                        break
                    result = await asyncio.to_thread(fetch_post_metrics, post["url"], exit_.url)
                    _report(cache, exit_, result, exits)
                    logger.info(
                        "post_metrics_fetched",
                        post_id=post["external_id"],
                        status=result.status,
                        http_status=result.http_status,
                        proxy_id=exit_.proxy["id"],
                        **{k: v for k, v in result.metrics.items() if v is not None},
                    )
                    if result.status == "ok":
                        sent = await publisher.publish(
                            RAW_POSTS_TOPIC, key=f"facebook:{post['external_id']}", value=_metrics_message(post, result)
                        )
                        stats["ok" if sent else "unsent"] += 1
                    else:
                        stats["unavailable" if result.status == "unavailable" else "blocked"] += 1
                    if index < len(posts) - 1:
                        await asyncio.sleep(
                            max(
                                0.0,
                                knob("fb_logged_out_delay_seconds")
                                + random.uniform(
                                    -knob("fb_logged_out_jitter_seconds"), knob("fb_logged_out_jitter_seconds")
                                ),
                            )
                        )
            finally:
                await publisher.stop()
    finally:
        if run_id:
            cache.delete(job_key)
            cache.delete(CRAWL_JOB_CANCEL_KEY_TMPL.format(run_id=run_id))
    logger.info("post_metrics_finished", run_id=run_id, **stats)
