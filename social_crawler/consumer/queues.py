"""Hàng đợi Redis song song với Kafka: làn ưu tiên, hàng đợi rảnh, page công khai, kênh Threads, làn YouTube và các vòng chờ chạy job rảnh."""

from __future__ import annotations

import asyncio
import os
import random
import time

import httpx
from aiokafka import AIOKafkaConsumer

from social_crawler.clients import proxy_provider
from social_crawler.clients.redis import RedisCache
from social_crawler.consumer.common import (
    CRAWL_JOB_KEY_TMPL,
    FACEBOOK_LOCAL_PROCESSING_KEY,
    FACEBOOK_LOCAL_QUEUE_KEY,
    LOCAL_ONLY_JOB_TYPES,
    TIKTOK_LEGACY_PROCESSING_KEY,
    TIKTOK_QUEUE_KEY,
    logger,
    page_feed_local_enabled,
    page_feed_switch_on,
)
from social_crawler.consumer.dispatch import find_local_queue_page, handle_request
from social_crawler.consumer.gates import (
    clear_leftover_job_key,
    facebook_search_waiting,
    hour_capped_account,
    pause_seconds,
    poll_paused,
    quiet_hours,
    quiet_seconds_left,
    retryable_failure,
)
from social_crawler.consumer.jobs import public_page as public_page_job
from social_crawler.consumer.jobs import threads_channel as threads_channel_job
from social_crawler.consumer.jobs import youtube as youtube_job
from social_crawler.consumer.process import sleep_interruptible
from social_crawler.db.proxy_settings import get_proxy_settings
from social_crawler.runtime import lanes, search_budget, tiktok_slots
from social_crawler.runtime.job_queue import JobQueue
from social_crawler.runtime.task_queue import is_platform_draining, restore_pending
from social_crawler.spiders.facebook.auth.public_comments import (
    PUBLIC_COMMENTS_QUEUE_KEY,
    public_comment_proxy_ids,
    queue_hold_reason,
)

# Làn ưu tiên (21/10/2026): danh sách Redis crawl_priority:<platform> - cinemark-api LPUSH job (vd. cào lại bài booking
# đang theo dõi mỗi ngày); vòng lặp nền tảng xả hết làn này TRƯỚC mỗi message Kafka, nên job ưu tiên luôn chạy trước hàng
# đợi thường. RPOP = vào trước ra trước trong làn.
PRIORITY_QUEUE_KEY_TMPL = "crawl_priority:{platform}"


# Kafka trống thì vẫn quay lại xem làn ưu tiên sau chừng này (không kẹt chờ message kế tiếp).
PRIORITY_POLL_SECONDS = 15


# Job đang chạy của làn ưu tiên nằm ở đây (LMOVE từ hàng đợi) tới khi xong mới xoá: restart / crash giữa chừng thì lần
# khởi động sau trả nó về hàng đợi thay vì mất (trước 22/10/2026 RPOP lấy hẳn ra - job dở là mất).
# Danh sách đang chạy riêng theo instance (như TikTok / YouTube): Mac và VPS dùng chung Redis, nên khởi động lại một máy chỉ được trả
# job của CHÍNH nó, không được trả nhầm job máy kia đang chạy (sẽ chạy trùng).
PRIORITY_LEGACY_PROCESSING_KEY_TMPL = "crawl_priority:{platform}:processing"
PRIORITY_PROCESSING_KEY_TMPL = PRIORITY_LEGACY_PROCESSING_KEY_TMPL + ":{instance}"


def legacy_recovery_enabled() -> bool:
    """RECOVER_LEGACY_PROCESSING=1: trả danh sách processing chung cũ (không hậu tố instance) về hàng đợi. Chỉ bật một lần."""
    return os.getenv("RECOVER_LEGACY_PROCESSING", "").strip() == "1"


def _priority_queue(platform: str) -> JobQueue:
    return JobQueue(
        PRIORITY_QUEUE_KEY_TMPL.format(platform=platform),
        PRIORITY_PROCESSING_KEY_TMPL.format(platform=platform, instance=lanes.INSTANCE_ID),
    )


def recover_priority_queue(platform: str) -> None:
    """Trả job ưu tiên còn dở của CHÍNH instance này về hàng đợi. Danh sách đang chạy chung cũ (không hậu tố, trước khi tách theo
    instance) CHỈ được trả khi đặt RECOVER_LEGACY_PROCESSING=1 (làm một lần lúc chuyển, trên đúng một máy, khi không còn bản cũ nào
    chạy): nếu trả mỗi lần khởi động thì job máy kia (bản cũ) đang chạy bị chạy trùng.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    cache = RedisCache()
    moved = _priority_queue(platform).recover(cache)
    if legacy_recovery_enabled():
        legacy = JobQueue(
            PRIORITY_QUEUE_KEY_TMPL.format(platform=platform),
            PRIORITY_LEGACY_PROCESSING_KEY_TMPL.format(platform=platform),
        )
        moved += legacy.recover(cache)
    if moved:
        logger.warning("priority_requests_recovered", platform=platform, count=moved)


def warn_instance_setup(platforms: list[str] | None = None) -> None:
    """Lúc khởi động: cảnh báo khi CRAWLER_INSTANCE_ID / FACEBOOK_SESSION_HOST chưa đặt (tên máy mặc định có thể đổi, làm mồ côi
    danh sách processing theo instance và lệch chủ phiên), và liệt kê danh sách processing còn mục của instance KHÁC để người vận hành
    thấy (khôi phục tay bằng scripts/recover_processing.py). Chỉ log, không đổi dữ liệu.

    Args:
        platforms: Các nền tảng đang chạy; mặc định cả ba nền tảng có làn ưu tiên.
    """
    missing = [name for name in ("CRAWLER_INSTANCE_ID", "FACEBOOK_SESSION_HOST") if not os.getenv(name, "").strip()]
    if missing:
        logger.warning("instance_env_not_configured", telegram=True, missing=missing, instance=lanes.INSTANCE_ID)
    cache = RedisCache()
    foreign = {}
    for pattern in (
        PRIORITY_LEGACY_PROCESSING_KEY_TMPL.format(platform="*") + ":*",
        IDLE_LEGACY_PROCESSING_KEY_TMPL.format(platform="*") + ":*",
    ):
        for key in cache.scan_keys(pattern):
            if key.endswith(f":{lanes.INSTANCE_ID}"):
                continue
            count = cache.list_length(key)
            if count:
                foreign[key] = count
    if foreign:
        logger.warning("processing_lists_of_other_instances", lists=foreign, instance=lanes.INSTANCE_ID)


async def drain_priority_queue(platform: str) -> None:
    """Xả làn ưu tiên của nền tảng. Job lỗi cạn proxy được xếp lại cuối hàng (như đường Kafka, tối đa
    exhausted_max_requeues lần) rồi nghỉ - cả 3 nền tảng chạy cùng lúc dễ cạn proxy, trước đây job đó bị bỏ luôn.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    cache = RedisCache()
    queue = _priority_queue(platform)
    while not is_platform_draining(platform):
        raw, request = await asyncio.to_thread(queue.claim, cache)
        if raw is None:
            return
        if not isinstance(request, dict):
            await asyncio.to_thread(queue.ack, cache, raw)
            continue
        logger.info(
            "priority_request_started", platform=platform, type=request.get("type"), run_id=request.get("run_id")
        )
        backoff = 0.0
        requeued = False
        try:
            await handle_request({**request, "platform": request.get("platform") or platform})
        except Exception as exc:  # noqa: BLE001 - một job lỗi không được chặn cả làn
            logger.error("priority_request_error", platform=platform, error=exc, request=request)
            if retryable_failure(exc):
                proxy_settings = await asyncio.to_thread(get_proxy_settings)
                retries = int(request.get("_proxy_exhausted_retries", 0))
                if retries < int(proxy_settings["exhausted_max_requeues"]):
                    # Gỡ khỏi processing + đẩy lên CUỐI hàng (các job ưu tiên khác chạy trước) là một script Lua nguyên tử:
                    # crash giữa chừng không để job vắng mặt ở cả hai nơi hay có bản trùng. Mục gốc đã được gỡ nên không ack nữa.
                    await asyncio.to_thread(
                        queue.requeue_replacing, cache, raw, {**request, "_proxy_exhausted_retries": retries + 1}
                    )
                    requeued = True
                    logger.info("priority_request_requeued", platform=platform, retries=retries + 1)
                else:
                    logger.error(
                        "priority_request_gave_up", telegram=True, platform=platform, retries=retries, request=request
                    )
                backoff = float(proxy_settings["exhausted_backoff_base_seconds"])
        # Không để trong finally: job bị huỷ giữa chừng (CancelledError) phải còn nằm trong processing để lần khởi động sau
        # trả về hàng đợi. Job đã xong mà chết trước dòng này thì chạy lại - run_id đã xong bị handle_request bỏ qua.
        if not requeued:
            await asyncio.to_thread(queue.ack, cache, raw)
        if backoff:
            logger.warning("priority_lane_proxy_exhausted_pausing", platform=platform, backoff_seconds=backoff)
            await sleep_interruptible(platform, backoff)
            return  # nhường cho vòng Kafka một lượt rồi mới xả tiếp


# Hàng đợi chỉ chạy trên Mac (22/12/2026): danh sách Redis crawl_local:facebook chứa job page_feed mà máy KHÔNG đặt
# FACEBOOK_PAGE_FEED_LOCAL=1 (VPS) nhận từ Kafka rồi chuyển sang (consumer/dispatch.handle_request). Chỉ máy có cờ xả nó - máy không có
# cờ không bao giờ lấy job ra, nên job nằm yên ở đây (không mất) tới khi Mac chạy.
LOCAL_QUEUE = JobQueue(FACEBOOK_LOCAL_QUEUE_KEY, FACEBOOK_LOCAL_PROCESSING_KEY)


def recover_local_queue(platform: str) -> None:
    """Trả job page_feed còn dở của lần chạy trước về hàng đợi. Chỉ máy có cờ FACEBOOK_PAGE_FEED_LOCAL=1 làm việc này
    (máy khác không sở hữu `processing` của Mac).

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    if platform != "facebook" or not page_feed_local_enabled():
        return
    moved = LOCAL_QUEUE.recover(RedisCache())
    if moved:
        logger.warning("local_requests_recovered", platform=platform, count=moved)


def _local_gate_reason(platform: str) -> str | None:
    """Lý do KHÔNG nên chạy job chỉ-Mac lúc này (giờ yên lặng / tài khoản chạm trần request của giờ), hoặc None nếu chạy được.
    Cùng điều kiện với wait_out_quiet_hours / wait_out_hourly_cap của đường Kafka nhưng chỉ kiểm tra, không chờ.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    if quiet_seconds_left(platform) > 0:
        return "quiet_hours"

    lane = lanes.current_lane()
    if lane is not None:
        account = lanes.lane_account(lane)
        if not account and lanes.only_hour_capped():
            return "hourly_cap"

        return None

    if hour_capped_account(platform):
        return "hourly_cap"

    return None


async def drain_local_queue(platform: str) -> bool:
    """Chạy TỐI ĐA MỘT job của hàng đợi crawl_local:facebook rồi trả về - chỉ khi máy này có cờ FACEBOOK_PAGE_FEED_LOCAL=1 và là
    vòng Facebook. Vòng lặp gọi lại mỗi lượt nên các cổng an toàn (giờ yên lặng, trần giờ, còn tài khoản) và khoảng nghỉ giữa
    các job chạy lại giữa hai job, giống đường Kafka. Giờ yên lặng / trần giờ thì KHÔNG lấy job ra (nằm yên trong hàng đợi). Job
    lỗi cạn proxy được xếp lại cuối hàng nguyên tử (tối đa exhausted_max_requeues lần, kèm mục pending để không bị xếp trùng) rồi nghỉ.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.

    Returns:
        True khi đã chạy một job (chỗ gọi nên nghỉ giữa các job), False khi không có gì chạy.
    """
    if platform != "facebook" or not page_feed_local_enabled():
        return False

    if is_platform_draining(platform):
        return False

    # Công tắc dashboard tắt: không lấy job ra (không mất, nằm yên tới khi bật hoặc quá hạn khi xả lại).
    if not await asyncio.to_thread(page_feed_switch_on):
        return False

    # Kiểm tra TRƯỚC khi lấy job: chưa chạy được thì job vẫn nằm trong hàng đợi, không bao giờ lấy ra rồi bỏ.
    reason = await asyncio.to_thread(_local_gate_reason, platform)
    if reason:
        logger.info("local_request_deferred", platform=platform, reason=reason)
        return False

    cache = RedisCache()
    raw, request = await asyncio.to_thread(LOCAL_QUEUE.claim, cache)
    if raw is None:
        return False

    if not isinstance(request, dict) or request.get("type") not in LOCAL_ONLY_JOB_TYPES:
        logger.warning("local_request_rejected", platform=platform, request=request)
        await asyncio.to_thread(LOCAL_QUEUE.ack, cache, raw)
        return False

    logger.info("local_request_started", platform=platform, type=request.get("type"), run_id=request.get("run_id"))
    backoff = 0.0
    try:
        await handle_request({**request, "platform": request.get("platform") or platform})
    except Exception as exc:  # noqa: BLE001 - một job lỗi không được chặn cả hàng đợi
        logger.error("local_request_error", platform=platform, error=exc, request=request)
        if retryable_failure(exc):
            proxy_settings = await asyncio.to_thread(get_proxy_settings)
            retries = int(request.get("_proxy_exhausted_retries", 0))
            if retries < int(proxy_settings["exhausted_max_requeues"]):
                await _requeue_local_job(platform, cache, raw, request, retries)
            else:
                logger.error(
                    "local_request_gave_up", telegram=True, platform=platform, retries=retries, request=request
                )
                await asyncio.to_thread(LOCAL_QUEUE.ack, cache, raw)

            backoff = float(proxy_settings["exhausted_backoff_base_seconds"])
        else:
            await asyncio.to_thread(LOCAL_QUEUE.ack, cache, raw)
    else:
        # Không để trong finally - xem drain_priority_queue: job bị huỷ giữa chừng phải còn ở processing để lần khởi động sau trả về.
        await asyncio.to_thread(LOCAL_QUEUE.ack, cache, raw)

    if backoff:
        logger.warning("local_lane_proxy_exhausted_pausing", platform=platform, backoff_seconds=backoff)
        await sleep_interruptible(platform, backoff)

    return True


async def _requeue_local_job(platform: str, cache: RedisCache, raw: str, request: dict, retries: int) -> None:
    """Xếp lại job chỉ-Mac vừa lỗi cạn proxy lên cuối hàng đợi. Đã có bản trùng page_url trong hàng đợi thì bỏ bản này (ack). Xếp lại là
    một bước nguyên tử (gỡ khỏi processing + đẩy bản mới) nên crash giữa chừng không mất job; Redis lỗi thì raise và job còn nằm
    ở processing để lần khởi động sau khôi phục.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        cache: Bộ nhớ đệm dùng cho thao tác.
        raw: Chuỗi gốc của job trong processing.
        request: Job vừa lỗi.
        retries: Số lần đã xếp lại trước đó.
    """
    duplicate = await asyncio.to_thread(
        find_local_queue_page, str(request.get("page_url") or ""), include_processing=False
    )
    if duplicate is not None:
        logger.info("local_request_duplicate_dropped", platform=platform, run_id=request.get("run_id"))
        await asyncio.to_thread(LOCAL_QUEUE.ack, cache, raw)
        return

    retry_request = {**request, "_proxy_exhausted_retries": retries + 1}
    await asyncio.to_thread(LOCAL_QUEUE.requeue_replacing, cache, raw, retry_request)

    # finish_task("failed") của dispatch đã gỡ mục pending: ghi lại để cinemark-api không xếp trùng page này.
    await _restore_pending_safely(retry_request)
    logger.info("local_request_requeued", platform=platform, retries=retries + 1)


async def _restore_pending_safely(request: dict) -> None:
    """Ghi lại mục pending của job vừa xếp lại; Redis lỗi chỉ log (job đã nằm an toàn trong hàng đợi)."""
    try:
        await asyncio.to_thread(restore_pending, request)
    except Exception as exc:  # noqa: BLE001 - mục pending chỉ để chống xếp trùng, không đáng làm hỏng vòng lặp
        logger.warning("task_pending_restore_failed", platform=request.get("platform"), error=exc)


# Hàng đợi rảnh (25/10/2026): danh sách Redis crawl_idle:<platform> cho job KHÔNG dùng tài khoản (post_metrics - cập nhật
# số bài Facebook bằng trang không đăng nhập). Chỉ chạy khi vòng lặp không có việc gì khác: Kafka trống sau khi đã xả làn
# ưu tiên, hoặc trong giờ yên lặng Meta. Job loại khác lọt vào đây bị bỏ - chúng cần tài khoản, không được chạy lúc nghỉ.
IDLE_QUEUE_KEY_TMPL = "crawl_idle:{platform}"
# Danh sách đang chạy riêng theo instance - lý do như PRIORITY_PROCESSING_KEY_TMPL.
IDLE_LEGACY_PROCESSING_KEY_TMPL = "crawl_idle:{platform}:processing"
IDLE_PROCESSING_KEY_TMPL = IDLE_LEGACY_PROCESSING_KEY_TMPL + ":{instance}"
IDLE_JOB_TYPES = {"post_metrics"}


def _idle_queue(platform: str) -> JobQueue:
    return JobQueue(
        IDLE_QUEUE_KEY_TMPL.format(platform=platform),
        IDLE_PROCESSING_KEY_TMPL.format(platform=platform, instance=lanes.INSTANCE_ID),
    )


def recover_idle_queue(platform: str) -> None:
    """Trả job rảnh còn dở của CHÍNH instance này về hàng đợi; danh sách chung cũ (không hậu tố) chỉ được trả khi
    RECOVER_LEGACY_PROCESSING=1, như recover_priority_queue.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    cache = RedisCache()
    moved = _idle_queue(platform).recover(cache)
    if legacy_recovery_enabled():
        legacy = JobQueue(
            IDLE_QUEUE_KEY_TMPL.format(platform=platform), IDLE_LEGACY_PROCESSING_KEY_TMPL.format(platform=platform)
        )
        moved += legacy.recover(cache)
    if moved:
        logger.warning("idle_requests_recovered", platform=platform, count=moved)


async def run_one_idle_job(platform: str) -> bool:
    """Chạy một job của hàng đợi rảnh (nếu có). True khi đã lấy ra một job (kể cả job bị bỏ / lỗi).

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    if is_platform_draining(platform):
        return False
    cache = RedisCache()
    queue = _idle_queue(platform)
    raw, request = await asyncio.to_thread(queue.claim, cache)
    if raw is None:
        return False
    requeued = False
    try:
        if not isinstance(request, dict) or request.get("type") not in IDLE_JOB_TYPES:
            logger.warning("idle_request_rejected", platform=platform, request=request)
        else:
            logger.info("idle_request_started", platform=platform, type=request["type"], run_id=request.get("run_id"))
            await handle_request({**request, "platform": request.get("platform") or platform})
    except Exception as exc:  # noqa: BLE001 - một job lỗi không được chặn vòng lặp
        logger.error("idle_request_error", platform=platform, error=exc, request=request)
        if isinstance(request, dict) and retryable_failure(exc):
            # Cạn proxy: xếp lại cuối hàng như các làn khác (tối đa exhausted_max_requeues lần) thay vì ack làm mất job.
            proxy_settings = await asyncio.to_thread(get_proxy_settings)
            retries = int(request.get("_proxy_exhausted_retries", 0))
            if retries < int(proxy_settings["exhausted_max_requeues"]):
                await asyncio.to_thread(
                    queue.requeue_replacing, cache, raw, {**request, "_proxy_exhausted_retries": retries + 1}
                )
                requeued = True
                logger.info("idle_request_requeued", platform=platform, retries=retries + 1)
            else:
                logger.error("idle_request_gave_up", telegram=True, platform=platform, retries=retries, request=request)
    # Không để trong finally - xem drain_priority_queue.
    if not requeued:
        await asyncio.to_thread(queue.ack, cache, raw)
    return True


# Đọc page không đăng nhập (03/11/2026): không dùng tài khoản và một job có thể chạy hàng chục phút, nên có worker song song
# riêng thay vì hàng đợi rảnh - job dài ở đó sẽ chiếm vòng lặp làn Facebook. cinemark-api nạp hàng đợi này khi nó vơi.
PUBLIC_PAGES_QUEUE_KEY = "crawl_public_pages:facebook"
PUBLIC_PAGES_PROCESSING_KEY = "crawl_public_pages:facebook:processing"
PUBLIC_PAGES_QUEUE = JobQueue(PUBLIC_PAGES_QUEUE_KEY, PUBLIC_PAGES_PROCESSING_KEY)
PUBLIC_PAGES_POLL_SECONDS = 15


def recover_public_pages_queue() -> None:
    """Khôi phục `public_pages_queue`."""
    cache = RedisCache()
    for proxy in public_page_job.list_public_page_proxies():
        cache.delete(public_page_job.RUNNING_KEY_TMPL.format(proxy_id=proxy["id"]))
    moved = PUBLIC_PAGES_QUEUE.recover(cache)
    if moved:
        logger.warning("public_pages_requests_recovered", count=moved)


async def _run_one_public_page(cache: RedisCache) -> bool:
    """Một vòng của worker. False khi không có việc để làm ngay. Hết proxy thì để job nằm yên trong hàng đợi, không lấy ra rồi
    bỏ: page đó đã được tính là vừa xếp nên sẽ phải chờ tới lượt sau.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
    """
    if is_platform_draining("facebook") or await asyncio.to_thread(facebook_search_waiting):
        return False
    if await asyncio.to_thread(public_page_job._pick_proxy, cache) is None:
        if public_page_job.should_pause_filler(cache):
            cache.set(public_page_job.PAUSED_KEY, 1, ttl_seconds=public_page_job.PAUSED_TTL_SECONDS)
        return False
    cache.delete(public_page_job.PAUSED_KEY)
    raw, request = await asyncio.to_thread(PUBLIC_PAGES_QUEUE.claim, cache)
    if raw is None:
        return False
    try:
        if isinstance(request, dict) and request.get("type") == "public_page":
            await handle_request({**request, "platform": "facebook"})
        else:
            logger.warning("public_pages_request_rejected", request=request)
    except public_page_job.PublicPageProxyUnavailable:
        await asyncio.to_thread(PUBLIC_PAGES_QUEUE.requeue, cache, raw)
        return False
    except Exception as exc:  # noqa: BLE001 - một job lỗi không được chặn worker; page được đọc lại ở lượt sau
        logger.error("public_page_request_error", error=exc, page_url=(request or {}).get("page_url"))
    # Không để trong finally - xem drain_priority_queue.
    await asyncio.to_thread(PUBLIC_PAGES_QUEUE.ack, cache, raw)
    return True


async def run_public_pages_worker(slot: int) -> None:
    """Chạy `public_pages_worker`.

    Args:
        slot: Vị trí của tác vụ trong nhóm worker.
    """
    cache = RedisCache()
    logger.info("public_pages_worker_started", slot=slot)
    while True:
        try:
            # Worker ngoài số proxy public x public_pages_per_proxy (proxy_settings) thì đứng chờ.
            worked = (slot < await asyncio.to_thread(public_page_job.active_workers)) and await _run_one_public_page(
                cache
            )
        except Exception as exc:  # noqa: BLE001 - Redis / DB chập chờn: run() coi worker kết thúc là lỗi cả tiến trình
            logger.error("public_pages_worker_error", slot=slot, error=exc)
            worked = False
        if not worked:
            await asyncio.sleep(PUBLIC_PAGES_POLL_SECONDS)


# Bình luận Facebook ẩn danh nhiều proxy (02/12/2026): setting public_comments_proxy_ids = "42,43" -> worker thứ i dùng proxy thứ i,
# chạy song song. Vòng Kafka facebook_public chỉ chuyển job vào hàng đợi này (dispatch.handle_request). Worker chờ khi proxy của
# nó đang cooldown / hết hạn mức ngày, hoặc khi tìm kiếm Facebook đang chờ (như cổng của chế độ một proxy).
PUBLIC_COMMENTS_QUEUE = JobQueue(PUBLIC_COMMENTS_QUEUE_KEY)


def recover_public_comments_queue() -> None:
    """Khôi phục `public_comments_queue`."""
    moved = PUBLIC_COMMENTS_QUEUE.recover(RedisCache())
    if moved:
        logger.warning("public_comments_requests_recovered", count=moved)


async def _run_one_public_comments(cache: RedisCache, slot: int) -> bool:
    """Chạy `one_public_comments`.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        slot: Vị trí của tác vụ trong nhóm worker.
    """
    proxy_ids = await asyncio.to_thread(public_comment_proxy_ids)
    if slot >= len(proxy_ids):
        return False
    proxy_id = proxy_ids[slot]
    if await asyncio.to_thread(queue_hold_reason, cache, proxy_id) or await asyncio.to_thread(facebook_search_waiting):
        return False
    raw, request = await asyncio.to_thread(PUBLIC_COMMENTS_QUEUE.claim, cache)
    if raw is None:
        return False
    try:
        if isinstance(request, dict):
            await handle_request({**request, "_proxy_id": proxy_id})
        else:
            logger.warning("public_comments_request_rejected", request=request)
    except Exception as exc:  # noqa: BLE001 - một bài lỗi không được chặn worker; job đã được báo lỗi trong handle_request
        logger.error("public_comments_request_error", slot=slot, proxy_id=proxy_id, error=exc)
    await asyncio.to_thread(PUBLIC_COMMENTS_QUEUE.ack, cache, raw)
    return True


async def run_public_comments_worker(slot: int) -> None:
    """Chạy `public_comments_worker`.

    Args:
        slot: Vị trí của tác vụ trong nhóm worker.
    """
    cache = RedisCache()
    logger.info("public_comments_worker_started", slot=slot)
    while True:
        try:
            worked = await _run_one_public_comments(cache, slot)
        except Exception as exc:  # noqa: BLE001 - Redis / DB chập chờn: run() coi worker kết thúc là lỗi cả tiến trình
            logger.error("public_comments_worker_error", slot=slot, error=exc)
            worked = False
        if not worked:
            await asyncio.sleep(PUBLIC_PAGES_POLL_SECONDS)


# Kênh Threads không đăng nhập (13/11/2026): như page Facebook không đăng nhập - không tài khoản, job dài, nên worker riêng chạy
# cùng vòng Threads. cinemark-api nạp hàng đợi khi nó vơi.
def recover_threads_channel_queue() -> None:
    """Khôi phục `threads_channel_queue`."""
    cache = RedisCache()
    for slot in range(threads_channel_job.MAX_WORKERS):
        cache.delete(threads_channel_job.RUNNING_KEY_TMPL.format(slot=slot))
    moved = threads_channel_job.QUEUE.recover(cache)
    if moved:
        logger.warning("threads_channel_requests_recovered", count=moved)


async def _run_one_threads_channel(cache: RedisCache, slot: int) -> bool:
    """Chạy `one_threads_channel`.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        slot: Vị trí của tác vụ trong nhóm worker.
    """
    if is_platform_draining("threads"):
        return False
    if await asyncio.to_thread(threads_channel_job.pick_exit, cache) is None:
        return False
    raw, request = await asyncio.to_thread(threads_channel_job.QUEUE.claim, cache)
    if raw is None:
        return False
    try:
        if isinstance(request, dict) and request.get("type") == "threads_channel":
            await handle_request({**request, "platform": "threads", "_slot": slot})
        else:
            logger.warning("threads_channel_request_rejected", request=request)
    except threads_channel_job.ThreadsChannelExitUnavailable:
        await asyncio.to_thread(threads_channel_job.QUEUE.requeue, cache, raw)
        return False
    except Exception as exc:  # noqa: BLE001 - một kênh lỗi không được chặn worker; lượt sau đọc lại
        logger.error("threads_channel_request_error", error=exc, page_url=(request or {}).get("page_url"))
    await asyncio.to_thread(threads_channel_job.QUEUE.ack, cache, raw)
    return True


async def run_threads_channel_worker(slot: int) -> None:
    """Chạy `threads_channel_worker`.

    Args:
        slot: Vị trí của tác vụ trong nhóm worker.
    """
    cache = RedisCache()
    logger.info("threads_channel_worker_started", slot=slot)
    while True:
        try:
            worked = slot < threads_channel_job.active_workers() and await _run_one_threads_channel(cache, slot)
        except Exception as exc:  # noqa: BLE001
            logger.error("threads_channel_worker_error", slot=slot, error=exc)
            worked = False
        if not worked:
            await asyncio.sleep(PUBLIC_PAGES_POLL_SECONDS)


# Làn YouTube (13/11/2026): không tài khoản, toàn HTTP nhẹ - youtube_lanes (proxy_settings) worker chạy song song trong tiến trình, đọc hàng
# đợi Redis mà vòng Kafka của YouTube chuyển sang (dispatch.handle_request). Tìm kiếm/kênh đi trước bình luận.
YOUTUBE_IDLE_POLL_SECONDS = 3
YOUTUBE_BLOCK_REST_SECONDS = float(os.getenv("YOUTUBE_BLOCK_REST_SECONDS", "60"))


def recover_youtube_queue() -> None:
    """Trả job YouTube đang chạy dở về hàng đợi: danh sách đang chạy của CHÍNH instance này, và khoá chung cũ (trước 12/12/2026) một
    lần - khoá cũ chỉ an toàn khi chỉ có một tiến trình (VPS hiện chạy một); sau lần khởi động đầu nó rỗng nên các lần sau không làm gì."""
    cache = RedisCache()
    moved = 0
    for processing_key in (youtube_job.PROCESSING_KEY, youtube_job.LEGACY_PROCESSING_KEY):
        # Hai hàng chờ chung một khoá đang chạy nên phải phân theo loại job để trả về đúng hàng của nó.
        scratch = JobQueue(processing_key, f"{processing_key}:recover")
        while True:
            raw, request = scratch.claim(cache)
            if raw is None:
                break
            kind = request.get("type") if isinstance(request, dict) else None
            queue = youtube_job.COMMENTS_QUEUE if kind == "comments" else youtube_job.SEARCH_QUEUE
            cache.requeue_claim(scratch.processing, queue.key, raw)
            moved += 1
    if moved:
        logger.warning("youtube_requests_recovered", count=moved)


async def _run_one_youtube_job(cache: RedisCache, lane: int) -> bool:
    """Chạy `one_youtube_job`.

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        lane: Luồng xử lý được chọn.
    """
    if is_platform_draining("youtube"):
        return False
    queue = youtube_job.SEARCH_QUEUE
    raw, request = await asyncio.to_thread(queue.claim, cache)
    if raw is None:
        queue = youtube_job.COMMENTS_QUEUE
        raw, request = await asyncio.to_thread(queue.claim, cache)
    if raw is None:
        return False
    rest = 0.0
    try:
        if isinstance(request, dict):
            await handle_request({**request, "platform": "youtube", "_lane": lane})
        else:
            logger.warning("youtube_request_rejected", request=request)
    except Exception as exc:  # noqa: BLE001 - một job lỗi không được chặn làn
        status = getattr(getattr(exc, "response", None), "status_code", None)
        if isinstance(exc, (httpx.ProxyError, httpx.ConnectError, httpx.ConnectTimeout)) or status == 407:
            # Proxy của làn hỏng: cho proxy nghỉ, trả job về hàng và chạy lại ngay bằng lối ra khác.
            proxy = youtube_job.current_proxy()
            youtube_job.mark_proxy_bad(proxy)
            logger.warning(
                "youtube_proxy_failed", lane=lane, had_proxy=bool(proxy), error=type(exc).__name__, telegram=True
            )
            await asyncio.to_thread(queue.requeue, cache, raw)
            await asyncio.sleep(2 if proxy else YOUTUBE_BLOCK_REST_SECONDS)
            return True
        if status in (403, 429):
            # YouTube đang chặn lối ra của làn này: trả job về hàng, làn nghỉ một nhịp rồi thử lại.
            logger.warning("youtube_lane_blocked", lane=lane, status=status, telegram=True)
            await asyncio.to_thread(queue.requeue, cache, raw)
            await asyncio.sleep(YOUTUBE_BLOCK_REST_SECONDS)
            return True
        logger.error("youtube_request_error", lane=lane, error=exc)
        rest = 1.0
    await asyncio.to_thread(queue.ack, cache, raw)
    if rest:
        await asyncio.sleep(rest)
    return True


async def run_youtube_lane(lane: int) -> None:
    """Chạy `youtube_lane`.

    Args:
        lane: Luồng xử lý được chọn.
    """
    lanes.set_worker_lane(lane)
    cache = RedisCache()
    # Khoá "job đang chạy" của làn (crawl_job:youtube:lane<N>, cả làn 0) còn sót từ tiến trình trước: dashboard hiện mãi "Đang thu thập".
    await asyncio.to_thread(clear_leftover_job_key, "youtube")
    logger.info("youtube_lane_started", lane=lane)
    while True:
        try:
            worked = lane < youtube_job.active_lanes() and await _run_one_youtube_job(cache, lane)
        except Exception as exc:  # noqa: BLE001 - Redis chập chờn: run() coi làn kết thúc là lỗi cả tiến trình
            logger.error("youtube_lane_error", lane=lane, error=exc)
            worked = False
        if not worked:
            await asyncio.sleep(YOUTUBE_IDLE_POLL_SECONDS)


# Làn TikTok (12/12/2026): TIKTOK_MAX_LANES worker đọc hàng đợi Redis mà vòng Kafka của TikTok chuyển sang (dispatch.handle_request).
# Mỗi worker phải xin chỗ ở bộ giới hạn dùng chung (runtime/tiktok_slots.py, đổi được ở dashboard) TRƯỚC khi lấy job, nên số job chạy
# thật = min(giới hạn, số worker) và không phụ thuộc số partition. Worker nào hết chỗ thì đứng chờ, job nằm yên trong hàng đợi.
# Một hàng đợi duy nhất, vào trước ra trước (LPUSH + LMOVE từ đầu kia), giữ đúng thứ tự đến của Kafka.
# Worker đánh số từ 1 (làn 0 trùng khoá crawl_job:tiktok với vòng Kafka). Danh sách đang chạy riêng theo instance để restart một tiến
# trình không trả nhầm job tiến trình khác đang chạy.
TIKTOK_PROCESSING_KEY = f"{TIKTOK_QUEUE_KEY}:processing:{lanes.INSTANCE_ID}"
TIKTOK_QUEUE = JobQueue(TIKTOK_QUEUE_KEY, TIKTOK_PROCESSING_KEY)
TIKTOK_IDLE_POLL_SECONDS = 3
# Khoá độc quyền theo định danh job (từ khoá / bài / kênh): hai worker không chạy cùng lúc cùng một thứ (hai lượt cào cùng từ khoá
# tranh nhau tập video đã gửi và cùng đốt proxy). Job gặp khoá đang bị giữ được xếp lại cuối hàng, worker nghỉ chừng này giây.
TIKTOK_LOCK_KEY_TMPL = "crawl_tiktok:lock:{identity}"
TIKTOK_LOCK_PATTERN = "crawl_tiktok:lock:*"
TIKTOK_LOCK_TTL_SECONDS = proxy_provider.LANE_PORT_TTL_SECONDS  # dài hơn job lâu nhất, như cổng lane
TIKTOK_BUSY_REQUEUE_SECONDS = 1.0
# Khoá được gia hạn định kỳ khi job còn chạy (TTL cố định có thể hết trước khi job xong -> worker khác chạy trùng cùng từ khoá).
TIKTOK_LOCK_RENEW_SECONDS = max(1, TIKTOK_LOCK_TTL_SECONDS // 3)


def tiktok_job_identity(request: dict) -> str | None:
    """Định danh để khoá độc quyền: bình luận theo bài, video kênh theo kênh, còn lại (tìm kiếm / hashtag) theo keyword_id (không có
    thì theo chuỗi từ khoá). None = không đủ thông tin, không khoá.

    Args:
        request: Yêu cầu cần xử lý.
    """
    kind = request.get("type") or "search"
    if kind == "comments":
        value = request.get("post_id") or request.get("video_id")
    elif kind == "channel_videos":
        value = request.get("sec_uid") or request.get("username")
    else:
        value = request.get("keyword_id") or request.get("keyword")
    if not value:
        return None
    return f"{kind}:{value}"


def _tiktok_lock_owner(lane: int) -> str:
    return f"{lanes.INSTANCE_ID}:{lane}"


def recover_tiktok_queue() -> None:
    """Lúc khởi động: trả job TikTok đang chạy dở của CHÍNH instance này về hàng đợi, xoá khoá độc quyền và khoá "job đang chạy" còn
    sót của nó. Danh sách đang chạy chung cũ (trước 12/12/2026) cũng được trả một lần - chỉ an toàn khi chỉ có một tiến trình (VPS
    hiện chạy một); sau lần khởi động đầu nó rỗng nên các lần sau không làm gì."""
    cache = RedisCache()
    moved = TIKTOK_QUEUE.recover(cache)
    moved += JobQueue(TIKTOK_QUEUE_KEY, TIKTOK_LEGACY_PROCESSING_KEY).recover(cache)
    if moved:
        logger.warning("tiktok_requests_recovered", count=moved)
    for key in cache.scan_keys(TIKTOK_LOCK_PATTERN):
        owner = cache.get(key)
        if isinstance(owner, str) and owner.startswith(f"{lanes.INSTANCE_ID}:"):
            cache.delete_if_equals(key, owner)
    # Khoá "job đang chạy" không hậu tố là của vòng Kafka cũ (làn 0): không còn ai ghi, xoá để dashboard không hiện mãi.
    cache.delete(CRAWL_JOB_KEY_TMPL.format(platform="tiktok"))


async def _requeue_tiktok_after_exhaustion(cache: RedisCache, raw: str, request: dict) -> bool:
    """Job TikTok cạn proxy / không có cổng lease (exit 75): xếp lại CUỐI hàng đợi Redis với bộ đếm "_proxy_exhausted_retries"
    tăng thêm, như đường Kafka của các nền tảng khác (loop._requeue_after_proxy_exhaustion); chạm trần exhausted_max_requeues thì
    bỏ cuộc và báo Telegram. Gỡ khỏi danh sách đang chạy và đẩy bản mới là MỘT script Lua nguyên tử nên crash giữa chừng không mất job.
    True khi đã xếp lại (mục gốc đã được gỡ - chỗ gọi không cần ack nữa).

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        raw: Giá trị thô từ nguồn dữ liệu.
        request: Yêu cầu cần xử lý.
    """
    retries = int(request.get("_proxy_exhausted_retries", 0))
    proxy_settings = await asyncio.to_thread(get_proxy_settings)
    if retries >= int(proxy_settings["exhausted_max_requeues"]):
        logger.error(
            "proxy_exhausted_requeue_gave_up", telegram=True, platform="tiktok", retries=retries, request=request
        )
        return False
    # "_lane" là của worker vừa chạy: bỏ đi để lần sau worker nào lấy được cũng gắn lại, và dispatch không coi là đã qua hàng đợi.
    requeued = {key: value for key, value in request.items() if key != "_lane"}
    requeued["_proxy_exhausted_retries"] = retries + 1
    replaced = await asyncio.to_thread(TIKTOK_QUEUE.requeue_replacing, cache, raw, requeued)
    logger.info("proxy_exhausted_requeued", platform="tiktok", retries=retries + 1, request=request)
    return replaced


async def _renew_tiktok_lock(cache: RedisCache, lock_key: str, lock_owner: str) -> None:
    """Gia hạn khoá độc quyền của job TikTok đang chạy mỗi TIKTOK_LOCK_RENEW_SECONDS tới khi bị huỷ (job xong). Khoá không còn là
    của mình (hết hạn và người khác nhận) thì ngừng gia hạn và log; Redis lỗi chỉ log rồi thử lại ở nhịp sau (TTL còn dư).

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        lock_key: Khoá độc quyền của job.
        lock_owner: Giá trị khoá của worker này.
    """
    while True:
        await asyncio.sleep(TIKTOK_LOCK_RENEW_SECONDS)
        try:
            renewed = await asyncio.to_thread(cache.expire_if_equals, lock_key, lock_owner, TIKTOK_LOCK_TTL_SECONDS)
        except Exception as exc:  # noqa: BLE001 - Redis chập chờn không được làm hỏng job đang chạy
            logger.warning("tiktok_lock_renew_failed", key=lock_key, error=exc)
            continue
        if not renewed:
            logger.warning("tiktok_lock_lost", key=lock_key)
            return


async def _release_tiktok_job(cache: RedisCache, lock_key: str | None, lock_owner: str, skipped: bool) -> None:
    """Nhả cổng proxy của lane (bỏ qua khi job bị bỏ qua mà lane chưa lease cổng nào), khoá độc quyền và chỗ trong bộ giới hạn - luôn
    nhả đủ cả ba, kể cả khi một bước lỗi hoặc bị huỷ."""
    try:
        release_ports = True
        if skipped:
            release_ports = await asyncio.to_thread(tiktok_slots.lane_holds_ports)
        await tiktok_slots.finish_job(release_ports)
    finally:
        if lock_key:
            await asyncio.shield(asyncio.to_thread(cache.delete_if_equals, lock_key, lock_owner))


async def _run_one_tiktok_job(cache: RedisCache, lane: int) -> str:
    """Một vòng của worker TikTok. Trả về "idle" (không có chỗ hoặc hàng đợi rỗng), "done" (đã chạy / bỏ qua xong),
    "skipped" (bị Dừng / drain bỏ qua), "busy" (cùng từ khoá / bài / kênh đang chạy ở worker khác, đã xếp lại cuối hàng) hoặc
    "exhausted" (cạn proxy, đã xử lý xếp lại - chỗ gọi nghỉ theo backoff).

    Args:
        cache: Bộ nhớ đệm dùng cho thao tác.
        lane: Luồng xử lý được chọn.
    """
    if not await tiktok_slots.try_hold_slot():
        return "idle"
    try:
        raw, request = await asyncio.to_thread(TIKTOK_QUEUE.claim, cache)
    except BaseException:
        tiktok_slots.drop_slot()
        raise
    if raw is None:
        tiktok_slots.drop_slot()
        return "idle"
    if not isinstance(request, dict):
        logger.warning("tiktok_request_rejected", request=request)
        tiktok_slots.drop_slot()
        await asyncio.to_thread(TIKTOK_QUEUE.ack, cache, raw)
        return "done"
    lock_key = None
    lock_owner = _tiktok_lock_owner(lane)
    identity = tiktok_job_identity(request)
    if identity:
        lock_key = TIKTOK_LOCK_KEY_TMPL.format(identity=identity)
        try:
            locked = await asyncio.to_thread(cache.set_nx, lock_key, lock_owner, TIKTOK_LOCK_TTL_SECONDS)
        except BaseException:
            tiktok_slots.drop_slot()
            raise
        if not locked:
            # Cùng định danh đang chạy ở worker khác: trả về CUỐI hàng (không tính vào bộ đếm cạn proxy) và nhả chỗ.
            tiktok_slots.drop_slot()
            await asyncio.to_thread(TIKTOK_QUEUE.requeue, cache, raw)
            logger.info("tiktok_job_busy_requeued", lane=lane, identity=identity, run_id=request.get("run_id"))
            return "busy"
    outcome = "done"
    skipped = False
    retryable = False
    renew_task = None
    if lock_key:
        renew_task = asyncio.create_task(_renew_tiktok_lock(cache, lock_key, lock_owner))
    try:
        try:
            skipped = bool(await handle_request({**request, "platform": "tiktok", "_lane": lane}))
        except Exception as exc:  # noqa: BLE001 - một job lỗi không được chặn làn
            logger.error("crawl_request_error", platform="tiktok", error=exc, request=request)
            retryable = retryable_failure(exc)
    finally:
        # Dừng gia hạn trước khi nhả khoá (nếu không, nhịp gia hạn cuối có thể chạy sau lúc xoá). try/finally lồng: lần huỷ thứ hai
        # đúng lúc đang chờ task gia hạn cũng không được bỏ qua việc nhả cổng / khoá / chỗ.
        try:
            if renew_task is not None:
                renew_task.cancel()
                await asyncio.gather(renew_task, return_exceptions=True)
        finally:
            # Nhả khoá TRƯỚC khi xếp lại để worker khác lấy lại job không gặp lại chính khoá này.
            await _release_tiktok_job(cache, lock_key, lock_owner, skipped)
    if skipped:
        outcome = "skipped"
    acked = False
    if retryable:
        acked = await _requeue_tiktok_after_exhaustion(cache, raw, request)
        outcome = "exhausted"
    # Không để trong finally: job bị huỷ giữa chừng phải còn nằm trong processing để lần khởi động sau trả về hàng đợi.
    if not acked:
        await asyncio.to_thread(TIKTOK_QUEUE.ack, cache, raw)
    return outcome


async def run_tiktok_lane(lane: int) -> None:
    """Worker TikTok số `lane` (từ 1): lặp lấy job từ hàng đợi Redis (khi bộ giới hạn còn chỗ), chạy, nghỉ giữa hai job; cạn proxy thì
    xếp lại job và nghỉ theo backoff tăng dần. Đặt worker_lane để cổng proxy và khoá "job đang chạy" của job gắn đúng làn này.

    Args:
        lane: Luồng xử lý được chọn.
    """
    lanes.set_worker_lane(lane)
    cache = RedisCache()
    # Khoá "job đang chạy" của làn còn sót từ tiến trình trước (dashboard hiện mãi "Đang thu thập" nếu không xoá).
    await asyncio.to_thread(clear_leftover_job_key, "tiktok")
    logger.info("tiktok_lane_started", lane=lane)
    exhausted_streak = 0
    while True:
        try:
            outcome = await _run_one_tiktok_job(cache, lane)
        except Exception as exc:  # noqa: BLE001 - Redis chập chờn: run() coi làn kết thúc là lỗi cả tiến trình
            logger.error("tiktok_lane_error", lane=lane, error=exc)
            outcome = "idle"
        if outcome == "idle":
            await asyncio.sleep(TIKTOK_IDLE_POLL_SECONDS)
            continue
        if outcome == "busy":
            # Nghỉ ngắn để không quay vòng gấp khi đầu hàng toàn job đang bị khoá.
            await asyncio.sleep(TIKTOK_BUSY_REQUEUE_SECONDS)
            continue
        if outcome == "exhausted":
            # Backoff tăng dần theo số lần liên tiếp của làn này (như vòng Kafka), cùng cài đặt exhausted_* ở dashboard.
            exhausted_streak += 1
            proxy_settings = await asyncio.to_thread(get_proxy_settings)
            backoff = min(
                float(proxy_settings["exhausted_backoff_base_seconds"])
                * (float(proxy_settings["exhausted_backoff_growth_factor"]) ** (exhausted_streak - 1)),
                float(proxy_settings["exhausted_backoff_max_seconds"]),
            )
            logger.warning(
                "platform_proxy_exhausted_pausing",
                platform="tiktok",
                consecutive_hits=exhausted_streak,
                backoff_seconds=round(backoff, 1),
            )
            await sleep_interruptible("tiktok", backoff)
            continue
        exhausted_streak = 0
        if outcome == "skipped" or is_platform_draining("tiktok"):
            continue
        # Khoảng nghỉ giữa hai job của một làn (như vòng Kafka trước đây, nhóm other_job); chỗ và cổng đã nhả nên làn khác chạy tiếp.
        pause = await asyncio.to_thread(pause_seconds, "other_job")
        logger.info("inter_request_pause", platform="tiktok", seconds=round(pause, 1))
        await sleep_interruptible("tiktok", pause)


async def wait_out_hourly_cap(consumer: AIOKafkaConsumer, platform: str) -> None:
    """Tài khoản chạm trần request của giờ: tạm dừng nhận job tới đầu giờ sau (cộng chút ngẫu nhiên), như giờ yên lặng -
    việc được rải ra cả ngày thay vì một tài khoản bắn hết hạn mức trong một hai giờ. Làn Facebook đổi sang tài khoản
    khác còn request trong giờ trước (lanes.lane_account bỏ qua tài khoản chạm trần), chỉ dừng khi mọi tài khoản dùng
    được đều đã chạm trần giờ."""
    lane = lanes.current_lane()
    if platform == "facebook" and lane is not None:
        account = await asyncio.to_thread(lanes.lane_account, lane)
        if account or not await asyncio.to_thread(lanes.only_hour_capped):
            return
        account = "all"
    else:
        account = await asyncio.to_thread(hour_capped_account, platform)
        if not account:
            return
    wait = search_budget.seconds_to_next_hour() + random.uniform(60, 300)
    logger.info(
        "hourly_cap_pausing",
        platform=platform,
        account=account,
        lane=lane,
        cap=search_budget.hourly_cap(platform),
        minutes=round(wait / 60),
    )
    consumer.pause(*consumer.assignment())
    deadline = time.time() + wait
    try:
        while time.time() < deadline and not is_platform_draining(platform):
            if not await run_one_idle_job(platform):
                await poll_paused(consumer, int(min(60, max(1, deadline - time.time())) * 1000))
    finally:
        consumer.resume(*consumer.assignment())
    logger.info("hourly_cap_resumed", platform=platform, account=account)


async def wait_out_quiet_hours(consumer: AIOKafkaConsumer, platform: str) -> None:
    """Tạm dừng nhận message (consumer.pause) nhưng vẫn poll để giữ chỗ trong group, tới khi hết giờ yên lặng."""
    left = quiet_seconds_left(platform)
    if left <= 0:
        return
    logger.info("quiet_hours_pausing", platform=platform, minutes=round(left / 60), window=quiet_hours())
    consumer.pause(*consumer.assignment())
    try:
        while quiet_seconds_left(platform) > 0 and not is_platform_draining(platform):
            # Job không dùng tài khoản (hàng đợi rảnh) vẫn chạy được trong giờ yên lặng - giờ này là để che tài khoản.
            if not await run_one_idle_job(platform):
                await poll_paused(consumer, 60_000)
    finally:
        consumer.resume(*consumer.assignment())
    logger.info("quiet_hours_resumed", platform=platform)
