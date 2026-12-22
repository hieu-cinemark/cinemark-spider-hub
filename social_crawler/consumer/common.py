"""Hằng số, lỗi job và đường dẫn dùng chung của consumer."""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path
from typing import Any

from social_crawler.clients.redis import RedisCache
from social_crawler.constants import META_PLATFORMS
from social_crawler.constants.tiktok import PROXY_EXHAUSTED_EXIT_CODE, SEARCH_PAUSED_EXIT_CODE
from social_crawler.core.logger import get_logger
from social_crawler.db.proxy_settings import get_setting_or
from social_crawler.runtime import pool

logger = get_logger(__name__)


# Mỗi nền tảng một consumer group - xem docstring module để biết lý do. Các key khớp với
# mọi nền tảng có thể xuất hiện trong trường "platform" của một crawl request (mỗi cái cần
# vòng lặp độc lập riêng ở đây). Crawl hashtag TikTok dùng chung group "tiktok" với
# comments/refresh/nurture của nền tảng đó.
#
# Ghi chú vận hành cho người tiếp theo đổi tên một trong các group này (hoặc thêm nền tảng
# mới): một group id hoàn toàn mới chưa có offset nào được commit, và
# auto_offset_reset="earliest" bên dưới nghĩa là nó bắt đầu từ message cũ nhất còn giữ
# trên crawl_requests - phát lại mọi request đã xử lý trong khoảng đó như request mới
# (tiến trình scrapy/refresh token bị trùng). Trước khi đổi tên, seek group id mới về
# "latest" trước:
#   kafka-consumer-groups.sh --bootstrap-server <host> --group <new-group> \
#     --topic crawl_requests --reset-offsets --to-latest --execute
# (đã làm cho spider-hub.crawl-requests.{facebook,threads,tiktok} khi tách từ group duy
# nhất "spider-hub.crawl-requests".)
# facebook_public là nhãn worker nội bộ. Job của nó vẫn có platform=facebook,
# nhưng dùng topic riêng và không bao giờ dùng chung bước kiểm trước của lane tài khoản.
PLATFORM_CONSUMER_GROUPS = {
    "facebook": "spider-hub.crawl-requests.facebook",
    "facebook_public": "spider-hub.crawl-requests.facebook-public-comments",
    "threads": "spider-hub.crawl-requests.threads",
    "tiktok": "spider-hub.crawl-requests.tiktok",
    "youtube": "spider-hub.crawl-requests.youtube",
}


# Hàng đợi Redis của TikTok (12/12/2026): vòng Kafka của TikTok chỉ chuyển message vào đây (dispatch.handle_request), các worker
# (consumer/queues.run_tiktok_lane) lấy ra chạy - số job song song không phụ thuộc số partition của crawl_requests.
TIKTOK_QUEUE_KEY = "crawl_tiktok:queue"
# Danh sách đang chạy riêng theo từng instance (consumer/queues.TIKTOK_PROCESSING_KEY): restart một tiến trình chỉ trả job của chính nó.
# Khoá chung cũ (trước 12/12/2026) chỉ còn được đọc một lần lúc khởi động để trả job còn sót.
TIKTOK_LEGACY_PROCESSING_KEY = "crawl_tiktok:queue:processing"


def enabled_platforms() -> list[str]:
    """Vòng lặp nào chạy trên máy này (03/11/2026): Facebook có tài khoản chạy trên Mac, còn lại trên VPS, cùng Kafka/Redis - xem
    docs/facebook-local.md. Rỗng = tất cả. facebook_public gồm cả worker đọc page không đăng nhập. Tên sai thì dừng ngay: lặng lẽ
    bỏ một nền tảng sẽ làm message của nó nằm chờ mà không ai biết."""
    raw = os.getenv("CRAWLER_PLATFORMS", "")
    names = [name.strip() for name in raw.split(",") if name.strip()]
    unknown = [name for name in names if name not in PLATFORM_CONSUMER_GROUPS]
    if unknown:
        raise ValueError(f"CRAWLER_PLATFORMS chứa nền tảng chưa được hỗ trợ: {unknown}")
    return names or list(PLATFORM_CONSUMER_GROUPS)


SCRAPY_BIN = str(Path(sys.executable).parent / "scrapy")


PYTHON_BIN = sys.executable


REPO_ROOT = Path(__file__).resolve().parents[2]


SPIDER_BY_PLATFORM = {"facebook": "facebook_search", "threads": "threads_search"}


TIKTOK_HASHTAG_SPIDER = "tiktok_hashtag_search"


TIKTOK_KEYWORD_SPIDER = "tiktok_keyword_search"


TIKTOK_CHANNEL_VIDEOS_SPIDER = "tiktok_channel_videos"


# Cào bảng tin một Page Facebook có tài khoản (type="page_feed", khôi phục 22/12/2026).
FACEBOOK_PAGE_FEED_SPIDER = "facebook_page_feed"


# Job chỉ được chạy trên Mac (22/12/2026): máy KHÔNG đặt FACEBOOK_PAGE_FEED_LOCAL=1 (VPS) chuyển job sang hàng đợi Redis này
# (consumer/dispatch.py), máy có cờ (scripts/run_facebook_local.sh) tự xả nó (consumer/queues.drain_local_queue). Tên khoá phải khớp
# cinemark-api (app/clients/utils/crawl_queues.py). Redis dùng chung hai máy qua tunnel nên job nằm yên tới khi Mac chạy.
FACEBOOK_LOCAL_QUEUE_KEY = "crawl_local:facebook"
FACEBOOK_LOCAL_PROCESSING_KEY = "crawl_local:facebook:processing"
LOCAL_ONLY_JOB_TYPES = {"page_feed"}


def page_feed_switch_on() -> bool:
    """Công tắc dashboard (proxy_settings facebook_page_feed_enabled, mặc định tắt): tắt thì Mac cũng không chạy page_feed, job nằm
    yên ở crawl_local:facebook. Dòng proxy_settings cũ thiếu khoá thì coi như tắt."""
    return bool(get_setting_or("facebook_page_feed_enabled", False))


def page_feed_too_old(request: dict[str, Any], *, now: float | None = None) -> bool:
    """Job page_feed đã chờ quá facebook_page_feed_max_age_hours (tính từ published_at) thì bỏ - bài booking đã được lượt sau xếp lại.
    Job không có published_at coi như mới; max age = 0 là tắt kiểm tra."""
    max_age_hours = float(get_setting_or("facebook_page_feed_max_age_hours", 36))
    published_at = request.get("published_at")
    if max_age_hours <= 0 or not isinstance(published_at, (int, float)):
        return False
    now = time.time() if now is None else now
    return now - published_at > max_age_hours * 3600


def page_feed_local_enabled() -> bool:
    """Máy này có được chạy job page_feed không: chỉ khi đặt FACEBOOK_PAGE_FEED_LOCAL=1 (scripts/run_facebook_local.sh)."""
    return os.getenv("FACEBOOK_PAGE_FEED_LOCAL", "").strip().lower() in ("1", "true", "yes", "on")


# Worker hồ sơ kênh Threads (follower) - xem run_threads_profiles.
THREADS_PROFILES_MODULE = "social_crawler.spiders.threads.features.profiles.profiles"


class CrawlJobFailed(Exception):
    """Tiến trình con kết thúc không thành công. Consumer ghi `failed` và chạy tiếp - đây không
    phải crash của vòng lặp nền tảng."""


class CrawlJobSkipped(Exception):
    """Request không được tính là một lượt crawl đã hoàn thành (BFS drain, huỷ trước khi spider
    bắt đầu)."""


class TikTokSearchPaused(CrawlJobSkipped):
    """Tìm từ khoá TikTok đang nghỉ vì IP bị phạt (spiders/tiktok/search_pause.py): job gộp bỏ phần này, vẫn chạy hashtag."""


class CrawlJobRetryable(Exception):
    """Lượt crawl hỏng vì hạ tầng, bản thân request không sao (item không publish được lên Kafka): consumer xếp lại như
    lỗi cạn proxy, không ghi dấu đã xong."""


class QueueHandoffFailed(CrawlJobRetryable):
    """Không chuyển được request vào hàng đợi Redis (YouTube / TikTok) vì Redis lỗi: vòng Kafka KHÔNG commit message, đọc lại đúng nó
    sau một lúc (không tính vào bộ đếm cạn proxy)."""


# Spider thoát 0 nhưng kết quả lượt crawl (core/crawl_outcome.py) nói khác: process.run_subprocess đổi sang các mã riêng
# này để mọi job đi qua raise_for_returncode không phải tự đọc kết quả.
CRAWL_OUTCOME_FAILED_EXIT_CODE = 91
CRAWL_OUTCOME_RETRYABLE_EXIT_CODE = 92
CRAWL_OUTCOME_CANCELLED_EXIT_CODE = 93


def raise_for_returncode(returncode: int, context: str) -> None:
    """Phân loại mã thoát của tiến trình thu thập để bên gọi xử lý đúng trạng thái."""
    if returncode == PROXY_EXHAUSTED_EXIT_CODE:
        logger.warning("subprocess_proxy_exhausted", context=context, returncode=returncode)
        raise pool.ProxyPoolExhaustedError(context)
    if returncode == CRAWL_OUTCOME_CANCELLED_EXIT_CODE:
        raise CrawlJobSkipped(f"{context} cancelled")
    if returncode == SEARCH_PAUSED_EXIT_CODE:
        logger.info("subprocess_tiktok_search_paused", context=context)
        raise TikTokSearchPaused(f"{context} tiktok search paused")
    if returncode == CRAWL_OUTCOME_RETRYABLE_EXIT_CODE:
        logger.warning("subprocess_publish_failed_retrying", context=context)
        raise CrawlJobRetryable(context)
    if returncode != 0:
        logger.error("subprocess_failed", context=context, returncode=returncode)
        raise CrawlJobFailed(f"{context} (exit {returncode})")


# Mọi nền tảng có spider comments/replies riêng (xem
# social_crawler/spiders/<platform>/features/comments/).
COMMENTS_SPIDER_BY_PLATFORM = {
    "facebook": "facebook_comments",
    "threads": "threads_comments",
    "tiktok": "tiktok_comments",
}


# Facebook vẫn cần cache GraphQL của query comment. Threads chỉ cần cookie session tìm
# kiếm (reply qua REST text_feed). TikTok tự ký các request curl_cffi bằng danh tính
# synthetic cho mỗi lượt crawl (xem docstring module của
# spiders/tiktok/features/comments/comments.py - không dùng trình duyệt từ 2026-09-18),
# nên cũng không có trong tập này.
COMMENTS_PLATFORMS_NEEDING_CACHE = META_PLATFORMS


# Mọi nền tảng có cache token bootstrap bằng trình duyệt riêng (xem constants/facebook.py
# + constants/threads.py) - một request refresh_token chỉ định cái nào qua "platform" (mặc
# định facebook cho mọi message cũ/đã xếp hàng từ trước khi hỗ trợ nhiều nền tảng).
TOKEN_REFRESH_BOOTSTRAP_MODULE = {
    "facebook": "social_crawler.spiders.facebook.auth.bootstrap",
    "threads": "social_crawler.spiders.threads.auth.bootstrap",
    "tiktok": "social_crawler.spiders.tiktok.auth.bootstrap",
}


TOKEN_REFRESH_QUERY = "tin tức hôm nay"


CRAWL_JOB_KEY_TMPL = "crawl_job:{platform}"


def crawl_job_key(platform: str) -> str:
    """Key "job đang chạy" mà dashboard đọc. Làn Facebook thứ 2 trở đi (services/lanes.py) có key riêng
    crawl_job:facebook:lane<N> (25/10/2026) - trước đó hai làn ghi đè cùng một key, làn xong trước xoá nó trong khi làn
    kia vẫn chạy, nên dashboard không hiện job Facebook nào đang chạy. cinemark-api đọc cả các key làn.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    from social_crawler.runtime.lanes import current_lane, worker_lane

    if platform == "facebook_public":
        return "crawl_job:facebook:public"
    lane = current_lane() if platform == "facebook" else worker_lane() if platform in ("tiktok", "youtube") else None
    base = CRAWL_JOB_KEY_TMPL.format(platform=platform)
    # Làn YouTube đánh số từ 0 (số làn dùng để chia proxy): làn 0 cũng phải có hậu tố, nếu không nó trùng key không hậu tố của
    # vòng Kafka YouTube, và vòng đó xoá key này mỗi lần khởi động lại (clear_leftover_job_key) nên dashboard mất job đang chạy.
    if platform == "youtube" and lane is not None:
        return f"{base}:lane{lane}"
    if lane:
        return f"{base}:lane{lane}"
    return base


CRAWL_JOB_CANCEL_KEY_TMPL = "crawl_job_cancel:{run_id}"


CRAWL_JOB_CANCEL_PLATFORM_KEY_TMPL = "crawl_job_cancel_platform:{platform}"


# refresh_tracker của dashboard trước đây chỉ đọc dần consumer.log, nhưng consumer chạy
# trong terminal (stdout, không tee) không bao giờ ghi file đó - panel cứ ở "running" với 0
# dòng kể cả sau token_refresh_finished. Key này là tín hiệu xong bền vững (cùng prefix với
# mọi key RedisCache khác). TTL đủ cho dashboard kết nối lại chậm mà không để lại rác.
REFRESH_RESULT_KEY_TMPL = "token_refresh_result:{run_id}"


REFRESH_RESULT_TTL_SECONDS = 600


# Tần suất run_subprocess kiểm tra yêu cầu huỷ trong khi tiến trình crawl con đang chạy -
# đủ ngắn để nút Dừng trên dashboard phản hồi nhanh, đủ dài để không dồn Redis cho một job
# thường chạy vài phút.
JOB_CANCEL_POLL_SECONDS = 0.25


# SIGTERM trước (reactor Twisted của Scrapy bắt nó và tắt spider gọn gàng - đóng Kafka
# producer, flush log), chỉ SIGKILL nếu cách đó không kịp.
JOB_CANCEL_KILL_GRACE_SECONDS = 10.0


def mark_refresh_result(run_id: str | None, *, ok: bool) -> None:
    """Đánh dấu `refresh_result`."""
    if not run_id:
        return
    RedisCache().set(
        REFRESH_RESULT_KEY_TMPL.format(run_id=run_id),
        {"ok": ok},
        ttl_seconds=REFRESH_RESULT_TTL_SECONDS,
    )
