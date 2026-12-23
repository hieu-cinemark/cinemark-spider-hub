"""Job đọc một page Facebook không đăng nhập (type="public_page", 03/11/2026), chạy song song ở các worker riêng trong
consumer/queues.py (hàng đợi crawl_public_pages:facebook).

cinemark-api (source_pages.fill_public_pages_queue) thấy hàng đợi vơi là nạp thêm. Bài gửi lên raw_posts đúng dạng spider
page_feed, nên ingest và lịch giãn cách trang nguồn không phải đổi gì. Proxy = mọi dòng nền tảng public
không gán cho tài khoản nào; mỗi proxy chạy tối đa public_pages_per_proxy job cùng lúc (proxy_settings); bị chặn liền BLOCK_STRIKES lần thì nghỉ
COOLDOWN_MINUTES.
"""

from __future__ import annotations

import asyncio
import time
from collections import Counter
from typing import Any

from social_crawler.clients.kafka import RAW_POSTS_TOPIC, KafkaPublisher
from social_crawler.clients.redis import RedisCache
from social_crawler.constants.facebook import SEEN_POSTS_KEY, SEEN_POSTS_TTL_SECONDS
from social_crawler.consumer.common import (
    CRAWL_JOB_CANCEL_KEY_TMPL,
    CrawlJobFailed,
    CrawlJobRetryable,
    CrawlJobSkipped,
    logger,
)
from social_crawler.consumer.process import cancel_requested
from social_crawler.db.knobs import knob
from social_crawler.db.proxies import ProxyRow, list_public_page_proxies
from social_crawler.db.proxy_settings import get_setting
from social_crawler.runtime import lane_budget
from social_crawler.runtime.exit_pool import Exit, ExitPool, IpRelease, proxy_exit
from social_crawler.runtime.pool import build_proxy_url
from social_crawler.runtime.task_state import is_platform_draining
from social_crawler.spiders.facebook.features.public_page.public_page import BLOCKED_STATUSES, fetch_public_page

# Cùng một IP chạy song song là nhân đôi tốc độ request lên IP đó, nên mặc định mỗi IP một job.
# 13/11/2026: proxy = mọi dòng nền tảng "public" không gán tài khoản (chọn ở dashboard), số job mỗi proxy và khoảng nghỉ giữa
# hai page đọc từ proxy_settings. MAX_WORKERS worker được tạo sẵn; worker ngoài số proxy x số job mỗi proxy thì đứng chờ.
MAX_WORKERS = 32


def per_proxy() -> int:
    return max(1, int(get_setting("public_pages_per_proxy")))


def html_gap_seconds() -> float:
    return max(0.0, float(get_setting("public_pages_gap_seconds")))


def active_workers() -> int:
    by_proxy = len(list_public_page_proxies()) * per_proxy()
    return min(
        MAX_WORKERS, by_proxy, lane_budget.resolve(get_setting("public_pages_workers"), get_setting("lanes_total"))
    )


# #10 vẫn bị chặn sau hơn 40 phút trong lần đo 03/11/2026.
# Mẫu khoá Redis dùng chỗ {key} = id proxy (giữ nguyên tên khoá đang có trên VPS).
COOLDOWN_KEY_TMPL = "facebook:public_pages:proxy_cooldown:{key}"
STRIKES_KEY_TMPL = "facebook:public_pages:proxy_strikes:{key}"
# Proxy IP động (03/11/2026): lệnh chặn gắn với IP, nên IP đã đổi sang IP chưa bị chặn thì khỏi chờ hết cooldown. IP tĩnh không
# đổi nên vẫn nghỉ đủ COOLDOWN_MINUTES. IP từng bị chặn được nhớ riêng vì cổng xoay có thể quay lại IP cũ.
PROXY_BLOCKED_IP_KEY_TMPL = "facebook:public_pages:proxy_blocked_ip:{key}"
BLOCKED_IP_KEY_TMPL = "facebook:public_pages:blocked_ip:{ip}"
IP_CHECK_KEY_TMPL = "facebook:public_pages:ip_check:{key}"
# Nhịp theo phản hồi: dấu hiệu bị hạn chế làm chậm gấp đôi, job sạch giảm một nửa. IP đổi chưa chứng minh hạn chế đã hết, nên
# phải nghỉ tối thiểu MIN_REST_SECONDS x hệ số mới đo IP, và IP mới vẫn chạy với nhịp chậm đó.
PACE_KEY_TMPL = "facebook:public_pages:pace:{proxy_id}"
# Mở page và GraphQL lật trang bị chặn độc lập (đo 03/11/2026: #15 mở page được nhưng GraphQL bị từ chối qua nhiều IP). GraphQL bị
# chặn thì chỉ lật trang nghỉ, proxy vẫn đọc bài trong HTML; IP đổi không gỡ phần này vì lần đo đó đổi IP không có tác dụng.
FEED_COOLDOWN_KEY_TMPL = "facebook:public_pages:feed_cooldown:{key}"
FEED_STRIKES_KEY_TMPL = "facebook:public_pages:feed_strikes:{key}"
# Khoảng cách tối thiểu giữa hai lần mở page trên một proxy, nhân hệ số nhịp: #10 từng bị chuyển về login sau ~45 lần cách 8-14 giây.
HTML_GATE_KEY_TMPL = "facebook:public_pages:html_gate:{proxy_id}"
PACE_TTL_SECONDS = 86400
STATS_KEY_TMPL = "facebook:public_pages:stats:{hour}"
STATS_TTL_SECONDS = 7 * 86400
# Dòng "đang chạy" trên trang Hàng đợi; cinemark-api (crawl_jobs) đọc mọi crawl_job:facebook:public_page:*. Có TTL vì restart giữa
# job không chạy tới finally; lúc khởi động worker cũng xoá.
RUNNING_KEY_TMPL = "crawl_job:facebook:public_page:{proxy_id}"
RUNNING_TTL_SECONDS = 6 * 3600
BATCH_PUBLISH_TIMEOUT_SECONDS = 120
INFO_KEY_TMPL = "facebook:public_page_info:{url}"
INFO_TTL_SECONDS = 30 * 86400
# Hết proxy dùng được: báo cinemark-api ngừng xếp một lúc, không thì page bị tính là đã đọc và phải chờ tới hạn sau.
PAUSED_KEY = "facebook:public_pages:paused"
PAUSED_TTL_SECONDS = 600


_active: Counter[int] = Counter()
# Proxy public thấy ở lần chọn gần nhất (_pick_proxy) - should_pause_filler đọc từ đây, không hỏi DB thêm lần nữa.
_known_ids: set[int] = set()
_pick_lock = asyncio.Lock()


class PublicPageProxyUnavailable(CrawlJobRetryable):
    """Job trong hàng đợi phải chờ chỗ proxy; nó chưa được cào hay hoàn tất."""


def _list_exits() -> list[Exit]:
    """Mọi proxy public không gán tài khoản, theo thứ tự id (lấy proxy đầu tiên dùng được)."""
    return [proxy_exit(p) for p in sorted(list_public_page_proxies(), key=lambda row: row["id"])]


# Hai pool dùng chung danh sách proxy nhưng khoá riêng: mở page và GraphQL lật trang bị chặn độc lập.
_page_pool = ExitPool(
    "public_pages",
    _list_exits,
    strikes=lambda: knob("fb_public_pages_block_strikes"),
    cooldown_seconds=lambda: knob("fb_public_pages_cooldown_minutes") * 60,
    cooldown_key=COOLDOWN_KEY_TMPL,
    strikes_key=STRIKES_KEY_TMPL,
    ip_release=IpRelease(
        check_key=IP_CHECK_KEY_TMPL,
        exit_blocked_ip_key=PROXY_BLOCKED_IP_KEY_TMPL,
        blocked_ip_key=BLOCKED_IP_KEY_TMPL,
        check_seconds=lambda: knob("fb_public_pages_ip_check_seconds"),
        changed_log_event="public_pages_proxy_ip_changed",
    ),
    log=logger,
)
_feed_pool = ExitPool(
    "public_pages_feed",
    _list_exits,
    strikes=lambda: knob("fb_public_pages_block_strikes"),
    cooldown_seconds=lambda: knob("fb_public_pages_cooldown_minutes") * 60,
    cooldown_key=FEED_COOLDOWN_KEY_TMPL,
    strikes_key=FEED_STRIKES_KEY_TMPL,
)


def _pick_proxy(cache: RedisCache) -> ProxyRow | None:
    """Chọn proxy.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.

    Returns:
        Kết quả xử lý hoặc `None` khi không tạo được kết quả.
    """
    exits = _page_pool.exits()
    _known_ids.clear()
    _known_ids.update(int(e.key) for e in exits)

    def can_start(exit_: Exit) -> bool:
        proxy_id = int(exit_.key)
        if _active[proxy_id] >= per_proxy():
            return False
        return not cache.get(HTML_GATE_KEY_TMPL.format(proxy_id=proxy_id))

    picked = _page_pool.pick(cache, exits=exits, accept=can_start)
    if picked is None:
        return None
    return picked.proxy


def has_running_jobs() -> bool:
    return any(_active.values())


def should_pause_filler(cache: RedisCache) -> bool:
    """Chỉ dừng nạp hàng đợi khi hết proxy thật: proxy đang chạy job hoặc đang giữ khoảng cách giữa hai page thì sắp rảnh.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    gated = any(cache.get(HTML_GATE_KEY_TMPL.format(proxy_id=proxy_id)) for proxy_id in _known_ids)
    return not has_running_jobs() and not gated


def _pace(cache: RedisCache, proxy_id: int) -> int:
    return max(1, int(cache.get(PACE_KEY_TMPL.format(proxy_id=proxy_id)) or 1))


def _report(cache: RedisCache, proxy: ProxyRow, status: str, http_status: int, *, feed: bool = False) -> None:
    """feed=True: tín hiệu từ GraphQL lật trang, chỉ nghỉ phần lật trang; proxy vẫn đọc được HTML."""
    exit_ = proxy_exit(proxy)
    pace = _pace(cache, proxy["id"])
    pace_key = PACE_KEY_TMPL.format(proxy_id=proxy["id"])
    pool = _feed_pool if feed else _page_pool
    if status not in BLOCKED_STATUSES:
        pool.report(cache, exit_, blocked=False)
        if pace > 1:
            cache.set(pace_key, pace // 2, ttl_seconds=PACE_TTL_SECONDS)
        return
    pace = min(knob("fb_public_pages_max_pace"), pace * 2)
    cache.set(pace_key, pace, ttl_seconds=PACE_TTL_SECONDS)
    # Server hạn chế rõ ràng là đủ kết luận; không bao giờ gửi thêm hai job để xác nhận rate limit.
    started = pool.report(
        cache,
        exit_,
        blocked=True,
        status=status,
        immediate=status in {"rate_limited", "access_restricted"},
        # IP đổi chưa chứng minh hạn chế đã hết: nghỉ tối thiểu MIN_REST_SECONDS x hệ số nhịp rồi mới đo IP.
        ip_check_ttl=max(knob("fb_public_pages_ip_check_seconds"), knob("fb_public_pages_min_rest_seconds") * pace),
    )
    if not started:
        return
    logger.warning(
        "public_pages_feed_blocked" if feed else "public_pages_proxy_blocked",
        proxy_id=proxy["id"],
        status=status,
        http_status=http_status,
        cooldown_minutes=knob("fb_public_pages_cooldown_minutes"),
        pace=pace,
    )


def _record_stats(cache: RedisCache, proxy_id: int, result: Any, new_posts: int) -> None:
    """Đếm theo giờ, proxy và endpoint: HGETALL social_crawler:facebook:public_pages:stats:<YYYYMMDDHH> (giờ UTC)."""
    counts = {
        "html_ok": 1 if result.status == "ok" else 0,
        "html_blocked": 1 if result.status in BLOCKED_STATUSES else 0,
        "feed_ok": max(0, result.pages_fetched - 1),
        "feed_blocked": 1 if result.pagination_status in BLOCKED_STATUSES else 0,
        "new_posts": new_posts,
    }
    key = STATS_KEY_TMPL.format(hour=time.strftime("%Y%m%d%H", time.gmtime()))
    for name, amount in counts.items():
        if amount:
            cache.hincrby(key, f"proxy{proxy_id}:{name}", amount, ttl_seconds=STATS_TTL_SECONDS)


async def _publish_new_posts(
    cache: RedisCache, request: dict[str, Any], posts: list[dict[str, Any]], kafka: Any
) -> int:
    # dedupe=false (quét lại page phim đang chiếu, cinemark-api watch_pages.py, 10/11/2026): gửi lại cả bài đã thấy để ingest
    # cập nhật số tương tác.
    """Phát hành `new_posts`."""
    resend = str(request.get("dedupe", "true")).lower() == "false"
    fresh = posts if resend else [p for p in posts if not cache.get(f"{SEEN_POSTS_KEY}:{p['post_id']}")]
    if not fresh:
        return 0
    delivered = 0
    for post in fresh:
        seen_key = f"{SEEN_POSTS_KEY}:{post['post_id']}"
        if resend:
            cache.set(seen_key, 1, ttl_seconds=SEEN_POSTS_TTL_SECONDS)
        elif not cache.add_if_new(seen_key, SEEN_POSTS_TTL_SECONDS):
            continue
        try:
            sent = await kafka.publish(
                topic=RAW_POSTS_TOPIC,
                key=f"facebook:{post['post_id']}",
                value={
                    "platform": "facebook",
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
    # Worker chạy song song có thể đã nhận vài bài này; chỉ bài chưa gửi, chưa ai nhận mới cần thử lại.
    if any(not cache.get(f"{SEEN_POSTS_KEY}:{post['post_id']}") for post in fresh):
        raise CrawlJobRetryable(f"public page posts not delivered: {request['page_url']}")
    return delivered


async def run_public_page(request: dict[str, Any], *, bypass_drain: bool = False) -> None:
    """Chạy `public_page`."""
    url = request.get("page_url")
    if not url:
        raise CrawlJobFailed("public_page request missing page_url")
    try:
        max_pages = int(request.get("max_pages", knob("fb_public_pages_max_pages")))
        since_days = int(request.get("since_days", knob("fb_public_pages_since_days")))
        if max_pages < 0 or since_days <= 0:
            raise ValueError
    except TypeError, ValueError:
        raise CrawlJobFailed("public_page requires max_pages >= 0 and since_days > 0") from None
    cache = RedisCache()
    async with _pick_lock:
        proxy = await asyncio.to_thread(_pick_proxy, cache)
        if proxy is None:
            if should_pause_filler(cache):
                cache.set(PAUSED_KEY, 1, ttl_seconds=PAUSED_TTL_SECONDS)
            raise PublicPageProxyUnavailable("no public page proxy available")
        _active[proxy["id"]] += 1
        cache.set(
            HTML_GATE_KEY_TMPL.format(proxy_id=proxy["id"]),
            1,
            ttl_seconds=max(1, round(html_gap_seconds() * _pace(cache, proxy["id"]))),
        )
    # Lật trang đang nghỉ: chỉ đọc bài trong HTML, không gửi GraphQL và không đụng tiến trình cửa sổ ngày.
    if _feed_pool.in_cooldown(cache, proxy_exit(proxy)):
        max_pages = 1
    try:
        await _crawl_page(cache, request, url, proxy, max_pages, since_days)
    finally:
        _active[proxy["id"]] -= 1


async def _crawl_page(
    cache: RedisCache, request: dict[str, Any], url: str, proxy: ProxyRow, max_pages: int, since_days: int
) -> None:
    """Thu thập trang.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        request: Yêu cầu cần xử lý.
        url: Địa chỉ URL cần xử lý.
        proxy: Địa chỉ proxy dùng cho kết nối.
        max_pages: Số trang tối đa cần xử lý.
        since_days: Số ngày tính lùi từ thời điểm hiện tại.
    """
    run_id = request.get("run_id")
    running_key = RUNNING_KEY_TMPL.format(proxy_id=proxy["id"])
    cache.set(
        running_key,
        {"run_id": run_id, "type": "public_page", "keyword": url, "started_at": int(time.time())},
        ttl_seconds=RUNNING_TTL_SECONDS,
    )
    loop = asyncio.get_running_loop()
    kafka = KafkaPublisher()
    await kafka.start()
    new_posts = 0

    def publish_batch(posts: list[dict[str, Any]]) -> bool:
        """Chạy trong luồng của fetch: gửi xong trang này rồi mới đọc trang sau, để job bị ngắt vẫn giữ được phần đã lấy."""
        nonlocal new_posts
        try:
            new_posts += asyncio.run_coroutine_threadsafe(
                _publish_new_posts(cache, request, posts, kafka), loop
            ).result(BATCH_PUBLISH_TIMEOUT_SECONDS)
        except Exception as exc:  # noqa: BLE001 - dừng job, cửa sổ này không được ghi là đã đọc
            logger.warning("public_page_batch_publish_failed", page_url=url, error=exc)
            return False
        return True

    try:
        result = await asyncio.to_thread(
            fetch_public_page,
            url,
            build_proxy_url(proxy),
            max_pages=max_pages,
            since_days=since_days,
            cache=cache,
            should_stop=lambda: is_platform_draining("facebook") or cancel_requested(run_id=run_id),
            on_batch=publish_batch,
            request_interval=knob("fb_public_pages_request_interval") * _pace(cache, proxy["id"]),
        )
        # Lỗi gửi Kafka không nói gì về proxy: không tính vào chặn, cũng không được coi là job sạch để giảm nhịp.
        if result.status != "ok":
            await asyncio.to_thread(_report, cache, proxy, result.status, result.http_status)
        elif result.pagination_status in BLOCKED_STATUSES:
            await asyncio.to_thread(_report, cache, proxy, result.pagination_status, result.http_status, feed=True)
        elif result.pagination_status != "publish_failed":
            await asyncio.to_thread(_report, cache, proxy, "ok", result.http_status)
            if result.pages_fetched > 1:
                _feed_pool.report(cache, proxy_exit(proxy), blocked=False)
        if result.status != "ok":
            await asyncio.to_thread(_record_stats, cache, proxy["id"], result, 0)
            raise CrawlJobSkipped(f"public page {result.status}")
        # Bắt các bài chưa gửi được ở trên; bài đã gửi có dấu đã thấy nên không gửi lại.
        new_posts += await _publish_new_posts(cache, request, result.posts, kafka)
    finally:
        cache.delete(running_key)
        if run_id:
            cache.delete(CRAWL_JOB_CANCEL_KEY_TMPL.format(run_id=run_id))
        await kafka.stop()
    await asyncio.to_thread(_record_stats, cache, proxy["id"], result, new_posts)
    if result.pagination_status:
        logger.warning(
            "public_page_pagination_stopped",
            page_url=url,
            proxy_id=proxy["id"],
            pages_fetched=result.pages_fetched,
            stop_reason=result.stop_reason,
            status=result.pagination_status,
        )
    cache.set(INFO_KEY_TMPL.format(url=url), result.info, ttl_seconds=INFO_TTL_SECONDS)
    # Cùng key spider page_feed ghi: cinemark-api đọc để lưu page_id và giãn lịch trang không có bài mới.
    cache.set(
        f"page_feed_last:{url}",
        {
            "new": new_posts,
            "at": int(time.time()),
            "page_id": result.info.get("page_id"),
            "pages_fetched": result.pages_fetched,
            "stop_reason": result.stop_reason,
            "pagination_status": result.pagination_status,
            "windows_done": result.windows_done,
            "since_ts": result.since_ts,
            "until_ts": result.until_ts,
        },
        ttl_seconds=14 * 86400,
    )
    logger.info(
        "public_page_crawled",
        page_url=url,
        proxy_id=proxy["id"],
        followers=result.info.get("followers"),
        posts=len(result.posts),
        new_posts=new_posts,
        pages_fetched=result.pages_fetched,
        stop_reason=result.stop_reason,
        pagination_status=result.pagination_status,
        windows_done=result.windows_done,
        since_days=since_days,
    )
