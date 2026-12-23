"""Định tuyến một request crawl tới job tương ứng (kiểm tra huỷ / drain trước)."""

from __future__ import annotations

import time
from typing import Any

from social_crawler.clients.redis import RedisCache
from social_crawler.consumer.common import (
    FACEBOOK_LOCAL_PROCESSING_KEY,
    FACEBOOK_LOCAL_QUEUE_KEY,
    LOCAL_ONLY_JOB_TYPES,
    TIKTOK_QUEUE_KEY,
    CrawlJobFailed,
    CrawlJobSkipped,
    QueueHandoffFailed,
    logger,
    page_feed_local_enabled,
    page_feed_switch_on,
    page_feed_too_old,
)
from social_crawler.consumer.gates import finish_stale_job
from social_crawler.consumer.jobs import youtube as youtube_job
from social_crawler.consumer.jobs.accounts import _import_cookies, _nurture_accounts, _refresh_token
from social_crawler.consumer.jobs.channel_videos import run_channel_videos_spider
from social_crawler.consumer.jobs.comments import run_comments_spider
from social_crawler.consumer.jobs.page_feed import run_page_feed_spider
from social_crawler.consumer.jobs.post_metrics import run_post_metrics
from social_crawler.consumer.jobs.profiles import run_threads_profiles
from social_crawler.consumer.jobs.public_page import run_public_page
from social_crawler.consumer.jobs.search import run_spider
from social_crawler.consumer.jobs.threads_channel import ThreadsChannelExitUnavailable, run_threads_channel
from social_crawler.consumer.jobs.youtube import run_youtube_channel, run_youtube_comments, run_youtube_search
from social_crawler.consumer.process import cancel_requested, published_before_stop
from social_crawler.runtime.task_state import finish_task, is_platform_draining, start_task
from social_crawler.spiders.facebook.auth.public_comments import (
    PUBLIC_COMMENTS_QUEUE_KEY,
    public_comment_proxy_ids,
    public_mode,
)

# Job đã chạy xong theo run_id (31/10/2026): Kafka giao lại một message khi nhóm consumer chia lại partition giữa lúc
# job đang chạy (làn Facebook rảnh rút khỏi nhóm - consumer/gates.yield_partitions_while_no_account) - vị trí đọc bị đặt
# lại về message đó nên lần commit sau job không nhích qua nó. Một lượt nuôi 08:19 chạy lại 3 lần, mở lại tài khoản
# đang lỗi mỗi lần. Ghi run_id khi job kết thúc bình thường; message giao lại mang run_id đã xong thì bỏ qua.
_RUN_DONE_KEY_TMPL = "crawl_run_done:{run_id}"
_RUN_DONE_TTL_SECONDS = 2 * 86400


def _already_done(run_id: str | None) -> bool:
    if not run_id:
        return False
    try:
        return RedisCache().exists(_RUN_DONE_KEY_TMPL.format(run_id=run_id))
    except Exception:  # noqa: BLE001 - Redis lỗi thì chạy như cũ
        return False


def _mark_done(run_id: str | None) -> None:
    """Đánh dấu `done`.

    Args:
        run_id: Mã định danh lượt chạy.
    """
    if not run_id:
        return
    try:
        RedisCache().set(_RUN_DONE_KEY_TMPL.format(run_id=run_id), 1, ttl_seconds=_RUN_DONE_TTL_SECONDS)
    except Exception:  # noqa: BLE001
        logger.warning("crawl_run_done_mark_failed", run_id=run_id)


def _hand_off_to_redis_queue(queue_key: str, request: dict[str, Any]) -> None:
    """Đẩy request vào hàng đợi Redis cho các worker. Redis lỗi thì raise QueueHandoffFailed (retryable) để vòng Kafka không commit
    message - nếu nuốt lỗi rồi commit thì request mất hẳn.

    Args:
        queue_key: Khoá của hàng đợi.
        request: Yêu cầu cần xử lý.
    """
    try:
        RedisCache().lpush_json(queue_key, request)
    except Exception as exc:
        raise QueueHandoffFailed(f"could not hand request over to redis queue {queue_key}") from exc


def find_local_queue_page(page_url: str, *, include_processing: bool = True) -> dict[str, Any] | None:
    """Tìm job cùng page_url trong hàng đợi crawl_local:facebook (và job đang chạy dở của nó) - để một page không bị xếp hai lần.
    Trả về job tìm thấy hoặc None.

    Args:
        page_url: Đường dẫn page của job.
        include_processing: Tính cả job đang chạy (mặc định `True`); bỏ khi chính job đang cầm nằm ở đó.
    """
    if not page_url:
        return None

    cache = RedisCache()
    keys = [FACEBOOK_LOCAL_QUEUE_KEY]
    if include_processing:
        keys.append(FACEBOOK_LOCAL_PROCESSING_KEY)

    for key in keys:
        for item in cache.lrange_json(key):
            if isinstance(item, dict) and item.get("page_url") == page_url:
                return item

    return None


async def handle_request(request: dict[str, Any]) -> bool:
    """Trả về True khi request bị bỏ qua (Dừng / drain), để consumer lấy message Kafka kế tiếp
    mà không cần khoảng nghỉ giữa các request.

    Args:
        request: Yêu cầu cần xử lý.
    """
    platform = request.get("platform") or ""
    kind = request.get("type")
    # bypass_drain đánh dấu message mà cinemark-api gắn là lần kích hoạt có chủ đích riêng của
    # nó (comments/nurture/channel_videos), không phải phần tiếp tục của hàng tồn hàng loạt mà
    # lần Dừng muốn chặn - xem docstring publish_action_request phía cinemark-api. Cũng được
    # truyền xuống cả ba handler đó bên dưới (không chỉ cổng vào này): mỗi handler tự kiểm tra
    # định kỳ lại cùng các tín hiệu drain/huỷ cho cả nền tảng, trước/trong tiến trình con của
    # mình, và phải bỏ qua chúng theo cùng cách, nếu không một tín hiệu cũ từ lần Dừng trước sẽ
    # giết chính job mà bypass_drain muốn cho qua (đã xảy ra thật 2026-09-21 - một lượt nurture
    # bị SIGTERM bởi crawl_job_cancel_platform còn sót chỉ vài giây sau khi bắt đầu).
    bypass_drain = bool(request.get("bypass_drain"))

    # YouTube chạy theo làn (consumer/queues.run_youtube_lane): vòng Kafka chỉ chuyển message sang hàng đợi Redis của làn rồi
    # đọc tiếp, nên số job song song không phụ thuộc số partition. Làn gọi lại hàm này với "_lane" đã gắn.
    if platform == "youtube" and "_lane" not in request:
        queue = youtube_job.COMMENTS_QUEUE_KEY if kind == "comments" else youtube_job.SEARCH_QUEUE_KEY
        _hand_off_to_redis_queue(queue, request)
        return True

    # TikTok (12/12/2026): như YouTube - vòng Kafka chỉ chuyển message sang hàng đợi Redis rồi ack, các worker
    # (consumer/queues.run_tiktok_lane) xin chỗ ở bộ giới hạn (runtime/tiktok_slots.py) rồi gọi lại hàm này với "_lane" đã gắn.
    # Trước đây mỗi làn là một consumer Kafka và job cùng key tiktok:<keyword_id> dồn vào một partition nên chỉ chạy được 1 job.
    # Mục pending của job vẫn nằm đó (dashboard hiện "đang chờ") tới khi worker gọi start_task / finish_task.
    if platform == "tiktok" and "_lane" not in request:
        _hand_off_to_redis_queue(TIKTOK_QUEUE_KEY, request)
        return True

    # page_feed (22/12/2026): chỉ chạy trên Mac và chỉ khi công tắc dashboard facebook_page_feed_enabled bật. Job chờ quá
    # facebook_page_feed_max_age_hours (kể từ published_at) thì bỏ - ở đây là cổng chung cho cả Kafka lẫn crawl_local, và cũng để
    # máy khác không giữ job cũ trong hàng đợi. Máy không có FACEBOOK_PAGE_FEED_LOCAL=1 (VPS cùng đọc topic crawl_requests) hoặc công
    # tắc đang tắt KHÔNG chạy mà chuyển job sang hàng đợi Redis crawl_local:facebook rồi ack - Mac xả hàng đợi đó khi công tắc bật
    # (consumer/queues.drain_local_queue). Redis lỗi thì QueueHandoffFailed: vòng Kafka không commit, job không mất.
    if platform == "facebook" and kind in LOCAL_ONLY_JOB_TYPES:
        if page_feed_too_old(request):
            logger.info(
                "page_feed_stale_dropped",
                run_id=request.get("run_id"),
                page_url=request.get("page_url"),
                age_hours=round((time.time() - float(request["published_at"])) / 3600, 1),
            )
            finish_stale_job(request)
            return True

        if not page_feed_local_enabled() or not page_feed_switch_on():
            # Đã có job cùng page_url đang chờ / đang chạy trong crawl_local: không xếp thêm bản trùng (gỡ mục pending của bản này).
            try:
                duplicate = find_local_queue_page(str(request.get("page_url") or ""))
            except Exception as exc:
                raise QueueHandoffFailed("could not check crawl_local for a duplicate page") from exc

            if duplicate is not None:
                logger.info(
                    "local_only_request_duplicate", run_id=request.get("run_id"), page_url=request.get("page_url")
                )
                # Cùng run_id = chính message này được giao lại sau khi đã chuyển sang hàng đợi: không gỡ mục pending của nó.
                if duplicate.get("run_id") != request.get("run_id"):
                    finish_task(request, "skipped")

                return True

            _hand_off_to_redis_queue(FACEBOOK_LOCAL_QUEUE_KEY, request)
            logger.info("local_only_request_handed_off", platform=platform, type=kind, run_id=request.get("run_id"))
            return True

    # Bình luận Facebook ẩn danh nhiều proxy (02/12/2026): như YouTube - chuyển sang hàng đợi Redis, mỗi proxy một worker
    # (consumer/queues.run_public_comments_worker) gọi lại hàm này với "_proxy_id" đã gắn.
    if public_mode(request) and "_proxy_id" not in request and public_comment_proxy_ids():
        RedisCache().lpush_json(PUBLIC_COMMENTS_QUEUE_KEY, request)
        return True

    # Một lần Dừng chính xác theo từng job (POST /<platform>/jobs/{run_id}/stop của
    # cinemark-api - xem crawl_jobs.cancel_job) nhắm đúng run_id NÀY, được bấm khi nó còn đang
    # xếp hàng chứ chưa chạy. Luôn được tôn trọng, dù có bypass_drain hay không: khác với phép
    # kiểm tra drain cho cả nền tảng bên dưới (mà một lần kích hoạt có chủ đích phải vượt qua
    # được), tín hiệu này chỉ tồn tại vì người dùng đã bấm Dừng đúng job này.
    run_id = request.get("run_id")
    if _already_done(run_id):
        logger.info("request_skipped_already_done", platform=platform, run_id=run_id, type=kind or "search")
        start_task(request)  # chỉ gỡ mục pending: bản trùng của lượt theo lịch gửi lại cũng có mục pending riêng
        return True
    if run_id and cancel_requested(run_id=run_id):
        logger.info("request_skipped_job_cancel", platform=platform, run_id=run_id, type=kind or "search")
        finish_task(request, "skipped")
        return True

    # Dừng bỏ mọi thứ đã xếp hàng, kể cả các lần kích hoạt có chủ đích - bypass_drain chỉ cho
    # qua những gì được bấm *sau* lần Dừng đó. Không có cái này, các message nurture/comments
    # xếp hàng trước khi Dừng cứ lần lượt bắt đầu trong khi dashboard không hiện gì.
    # 02/11/2026: áp cho cả job thường, kể cả khi cờ drain đã bị gỡ hoặc hết hạn - một lần Run mới gỡ cờ thì hàng tồn cũ
    # của lúc Dừng từng được nhận lại. refresh_token/cookie_import không thuộc hàng tồn mà Dừng muốn bỏ (như cờ drain dưới).
    if kind not in ("refresh_token", "cookie_import") and platform and published_before_stop(request, platform):
        logger.info("request_skipped_stopped", platform=platform, run_id=run_id, type=kind or "search")
        finish_task(request, "skipped")
        return True

    if (
        kind not in ("refresh_token", "cookie_import")
        and not bypass_drain
        and platform
        and is_platform_draining(platform)
    ):
        logger.info("request_skipped_drain", platform=platform, type=kind or "search", post_id=request.get("post_id"))
        finish_task(request, "skipped")
        return True

    start_task(request)
    try:
        if platform == "youtube":
            # YouTube (13/11/2026): không tài khoản, chạy trong tiến trình - jobs/youtube.py.
            if kind == "comments":
                await run_youtube_comments(request)
            elif kind == "channel_videos":
                await run_youtube_channel(request)
            elif kind in (None, "search"):
                await run_youtube_search(request)
            else:
                raise CrawlJobSkipped(f"youtube does not support {kind}")
        elif request.get("type") == "refresh_token":
            await _refresh_token(request)
        elif request.get("type") == "cookie_import":
            await _import_cookies(request)
        elif request.get("type") == "comments":
            await run_comments_spider(request, bypass_drain=bypass_drain)
        elif request.get("type") == "channel_videos":
            await run_channel_videos_spider(request, bypass_drain=bypass_drain)
        elif request.get("type") == "page_feed":
            await run_page_feed_spider(request, bypass_drain=bypass_drain)
        elif request.get("type") == "post_metrics":
            await run_post_metrics(request, bypass_drain=bypass_drain)
        elif request.get("type") == "public_page":
            await run_public_page(request, bypass_drain=bypass_drain)
        elif request.get("type") == "threads_channel":
            await run_threads_channel(request, slot=int(request.get("_slot") or 0))
        elif request.get("type") == "profiles":
            await run_threads_profiles(request, bypass_drain=bypass_drain)
        elif request.get("type") == "nurture":
            await _nurture_accounts(request, bypass_drain=bypass_drain)
        elif request.get("type") == "cookie_check":
            # Đã xoá 04/11/2026. Message cũ còn trong Kafka không được rơi xuống nhánh search bên dưới.
            raise CrawlJobSkipped("cookie_check job was removed")
        else:
            await run_spider(request)
    except CrawlJobSkipped as exc:
        # Ghi lý do (28/10/2026): trước đó job chỉ hiện "Đã bỏ qua" trên dashboard, không có cách biết vì sao.
        logger.info(
            "crawl_job_skipped",
            platform=request.get("platform"),
            type=request.get("type") or "search",
            keyword=request.get("keyword"),
            lane=request.get("lane"),
            reason=str(exc),
        )
        finish_task(request, "skipped")
        _mark_done(run_id)
        return True
    except CrawlJobFailed as exc:
        finish_task(request, "failed", error=str(exc))
        _mark_done(run_id)
        return False
    except ThreadsChannelExitUnavailable:
        # Hết lối ra khả dụng: queues.py sẽ requeue để chạy lại, không đánh dấu Thất bại trên dashboard.
        raise
    except Exception:
        # Không đánh dấu xong: lỗi bất ngờ / cạn proxy được xếp lại (consumer/loop._requeue_after_proxy_exhaustion) với
        # cùng run_id và phải chạy được lần nữa.
        finish_task(request, "failed")
        raise
    finish_task(request, "done")
    _mark_done(run_id)
    return False


def _request_platform(request: dict[str, Any]) -> str | None:
    """Vòng lặp nền tảng nào nên nhận message này. Chỉ request refresh_token mới nhận mặc định
    "facebook" cũ mà chính _refresh_token đã dùng, cho message xếp hàng từ trước khi hỗ trợ
    nhiều nền tảng - một crawl request thường được kỳ vọng luôn đặt "platform" rõ ràng (xem
    run_spider, vốn không có mặc định như vậy). Đặt mặc định cho *mọi* loại message ở đây
    trước đây khiến một crawl request không có platform bị vòng lặp facebook nhận rồi lại bị
    từ chối ở đó là unsupported_platform; trả None cho trường hợp đó nghĩa là không vòng lặp
    nào nhận, nên nó rơi xuống dòng log nền tảng không nhận ra bên dưới, đúng như run_spider
    từng tự tạo ra.

    Args:
        request: Yêu cầu cần xử lý.
    """
    from social_crawler.spiders.facebook.auth.public_comments import public_mode

    if public_mode(request):
        return "facebook_public"
    if request.get("type") == "refresh_token":
        return request.get("platform", "facebook")
    return request.get("platform")
