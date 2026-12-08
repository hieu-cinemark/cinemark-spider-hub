"""Job tìm kiếm theo từ khoá / hashtag (type mặc định)."""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
import unicodedata
import zlib
from datetime import date
from typing import Any

from social_crawler.clients.redis import RedisCache
from social_crawler.constants import ALL_PLATFORMS
from social_crawler.consumer.common import (
    CRAWL_JOB_CANCEL_KEY_TMPL,
    SCRAPY_BIN,
    SPIDER_BY_PLATFORM,
    TIKTOK_HASHTAG_SPIDER,
    TIKTOK_KEYWORD_SPIDER,
    CrawlJobFailed,
    CrawlJobRetryable,
    CrawlJobSkipped,
    TikTokSearchPaused,
    crawl_job_key,
    logger,
    raise_for_returncode,
)
from social_crawler.consumer.process import run_subprocess
from social_crawler.consumer.sessions import ensure_facebook_session, ensure_threads_session
from social_crawler.db.proxy_settings import get_setting
from social_crawler.runtime import deep_cursor, lanes, search_budget
from social_crawler.spiders.tiktok import search_pause

DEFAULT_SWEEP_DAYS = 60  # khoảng 2 tháng


# Lượt quét hằng ngày chỉ phủ chừng này ngày gần nhất; đủ DEFAULT_SWEEP_DAYS chỉ một ngày mỗi tuần cho mỗi từ khoá (lệch ngày
# theo keyword_id để rải tải). 19/10/2026: quét 60 ngày (16 khoảng) cho 150 từ khoá MỖI NGÀY là phần lớn request của tài
# khoản FB, mà bài cũ hơn ~1 tuần gần như đã cào hết - số liệu của bài cũ do lượt comment/chụp số liệu cập nhật.
# 24/10/2026: 14 -> 4 ngày; dồn request sang từ khoá/nguồn mới thay vì lật lại bài cũ đã thấy.
# 28/10/2026 (người vận hành chọn, đã bỏ hạn mức request): 0 = mọi lượt quét đủ DEFAULT_SWEEP_DAYS (16 cửa sổ). Cửa sổ cũ
# đã thấy hết thì quy tắc FACEBOOK_NO_NEW_PAGES dừng từ khoá sớm, nên chi phí lượt sau thấp hơn lượt đầu nhiều.
DAILY_SWEEP_DAYS = int(os.getenv("FACEBOOK_DAILY_SWEEP_DAYS", "0"))


FULL_SWEEP_EVERY_DAYS = 7


async def _facebook_search_account(share: str | None = None) -> tuple[bool, str | None]:
    """(chạy được không, tài khoản của làn). Không chạy theo làn -> hạn mức theo con trỏ active chung như cũ. `share`:
    phần hạn mức job cần - làn đổi sang tài khoản còn phần đó nếu tài khoản đang giữ đã hết."""
    if lanes.current_lane() is None:
        return await asyncio.to_thread(search_budget.ensure_budget), None
    for _ in range(4):  # tài khoản hết hạn mức bị nhả -> làn nhận tài khoản khác, thử lại
        account = await asyncio.to_thread(lanes.account_for_job, share)
        if account is None:
            return False, None
        if await asyncio.to_thread(search_budget.ensure_budget, None, account):
            return True, account
    return False, None


# Lane của job tìm kiếm Facebook theo lịch (cinemark-api app/services/crawl_lanes.py, 27/10/2026):
# - "fresh": quét theo cửa sổ ngày (_sweep_days_for), tới max_pages của request mỗi cửa sổ;
# - "deep": đào bài cũ theo con trỏ của từ khoá (services/deep_cursor.py) - phần "deep" của hạn mức.
# Request không có lane (chạy tay từ dashboard) giữ cách quét cũ (_sweep_days_for).
LANES = ("fresh", "deep")


def _facebook_lane_args(request: dict[str, Any]) -> list[str]:
    """Tham số spider cho job có lane. Job đào mà từ khoá đã hết việc (đào xong, chưa tới ngày quét lại) -> bỏ qua."""
    lane = request["lane"]
    args = ["-a", f"budget_share={lane}"]
    if lane == "fresh":
        # Quét theo cửa sổ ngày như trước khi tách lane (28/10/2026, người vận hành chọn): Facebook chỉ trả ~2 trang cho
        # một lần tìm không lọc ngày, còn mỗi cửa sổ ngày được tính riêng - mặc định mọi lượt đủ DEFAULT_SWEEP_DAYS ngày
        # (7 ngày gần nhất mỗi ngày một cửa sổ, phần cũ hơn 5-6 ngày một cửa sổ), xem _sweep_days_for. Mỗi cửa sổ
        # tới max_pages của request (50/100 theo giai đoạn phim); cả từ khoá dừng sau FACEBOOK_NO_NEW_PAGES trang liên
        # tiếp không có bài mới. Không lọc "Bài viết gần đây" (chỉ trả vài trang rồi hết).
        return [*args, "-a", f"sweep_days={_sweep_days_for(request)}"]
    keyword_id = str(request.get("keyword_id") or "")
    if not keyword_id:
        raise CrawlJobSkipped("deep job without keyword_id")
    job = deep_cursor.next_job(keyword_id, request.get("released_at"))
    if job is None:
        raise CrawlJobSkipped("deep: keyword already dug to its floor")
    start, end = job["start"], job["end"]
    args += [
        "-a",
        f"deep_kind={job['kind']}",
        "-a",
        f"start_date={start.isoformat()}",
        "-a",
        f"end_date={end.isoformat()}",
        "-a",
        f"sweep_days={(end - start).days + 1}",
        "-a",
        f"sweep_window_days={deep_cursor.WINDOW_DAYS}",
    ]
    if request.get("released_at"):
        args += ["-a", f"released_at={request['released_at']}"]
    # Tab Video không lọc được theo ngày: chỉ chạy kèm lượt quét lại hằng tuần, không chạy ở mỗi job đào.
    if job["kind"] == "backfill":
        args += ["-a", "videos_pages=0"]
    logger.info("deep_job_planned", keyword_id=keyword_id, kind=job["kind"], start=str(start), end=str(end))
    return args


def _sweep_days_for(request: dict[str, Any]) -> int:
    """facebook_search nên quét bao nhiêu ngày. Spider neo các khoảng thời gian ở end_date
    (hoặc hôm nay) và lùi lại sweep_days (xem date_windows). Một khoảng ngày người dùng chọn
    được quy ra số ngày đó thay vì một query không lọc duy nhất mà Facebook sẽ giới hạn.
    Không có khoảng ngày - DEFAULT_SWEEP_DAYS."""
    start_raw, end_raw = request.get("start_date"), request.get("end_date")
    if start_raw and end_raw:
        start, end = date.fromisoformat(start_raw), date.fromisoformat(end_raw)
        return max((end - start).days + 1, 1)
    if start_raw:
        return max((date.today() - date.fromisoformat(start_raw)).days + 1, 1)  # noqa: DTZ011 - ngày theo giờ của máy chạy (VPS đặt múi giờ VN)
    keyword_id = str(request.get("keyword_id") or "")
    if not keyword_id or DAILY_SWEEP_DAYS <= 0 or DAILY_SWEEP_DAYS >= DEFAULT_SWEEP_DAYS:
        return DEFAULT_SWEEP_DAYS
    full_turn = (date.today().toordinal() + zlib.crc32(keyword_id.encode())) % FULL_SWEEP_EVERY_DAYS == 0  # noqa: DTZ011 - ngày theo giờ của máy chạy (VPS đặt múi giờ VN)
    return DEFAULT_SWEEP_DAYS if full_turn else DAILY_SWEEP_DAYS


# TikTok (16/11/2026, người vận hành chọn): mỗi job chạy CẢ feed hashtag lẫn tìm kiếm từ khoá cho cùng một cụm rồi gộp kết quả -
# "#BoSuaBay" còn tìm "Bo Sua Bay", "Bò Sữa Bay" còn đọc #bosuabay. Hai spider dùng chung tập video đã gửi (SEEN_POSTS_KEY) nên
# video trùng giữa hai đường không bị gửi lại. Job BFS (bước nhảy hashtag liên quan) giữ chỉ hashtag. Bật/tắt: proxy_settings
# .tiktok_combine_search (dashboard › Settings › Proxy), đọc mỗi job.
def _combine_enabled() -> bool:
    try:
        return bool(get_setting("tiktok_combine_search"))
    except Exception:  # noqa: BLE001 - không đọc được cấu hình thì giữ mặc định (bật)
        return True


def tiktok_hashtag_from_text(text: str) -> str:
    """ "Bò Sữa Bay" -> "bosuabay": bỏ dấu (đ -> d), bỏ ký tự không phải chữ/số, chữ thường - đúng dạng hashtag TikTok."""
    folded = unicodedata.normalize("NFD", text.replace("đ", "d").replace("Đ", "D"))
    return "".join(ch for ch in folded if ch.isascii() and ch.isalnum()).lower()


def tiktok_search_text_from_hashtag(tag: str) -> str:
    """ "#BoSuaBay" -> "Bo Sua Bay" (tách chữ hoa liền nhau); hashtag viết thường giữ nguyên - tìm kiếm TikTok vẫn khớp."""
    tag = tag.lstrip("#").strip()
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", tag).strip()


def _tiktok_runs(keyword: str, request: dict[str, Any]) -> list[tuple[str, list[str]]]:
    """Các lượt spider của một job TikTok, lượt chính (đúng dạng từ khoá) trước."""
    extra: list[str] = []
    if request.get("keyword_id"):
        extra += ["-a", f"keyword_id={request['keyword_id']}"]
    if request.get("max_pages"):
        extra += ["-a", f"max_pages={request['max_pages']}"]
    if request.get("bfs_depth"):
        extra += ["-a", f"bfs_depth={request['bfs_depth']}"]
    if request.get("movie_context"):
        extra += ["-a", f"movie_context={request['movie_context']}"]

    def hashtag_run(tag: str) -> tuple[str, list[str]]:
        return f"hashtag=#{tag}", [SCRAPY_BIN, "crawl", TIKTOK_HASHTAG_SPIDER, "-a", f"hashtag={tag}", *extra]

    def keyword_run(text: str) -> tuple[str, list[str]]:
        return f"keyword={text}", [SCRAPY_BIN, "crawl", TIKTOK_KEYWORD_SPIDER, "-a", f"keyword={text}", *extra]

    combine = _combine_enabled() and not request.get("bfs_depth")
    if keyword.startswith("#"):
        tag = keyword.lstrip("#").strip()
        runs = [hashtag_run(tag)]
        text = tiktok_search_text_from_hashtag(tag)
        if combine and len(text) >= 3:
            runs.append(keyword_run(text))
        return runs
    runs = [keyword_run(keyword.strip())]
    tag = tiktok_hashtag_from_text(keyword)
    if combine and len(tag) >= 3:
        runs.append(hashtag_run(tag))
    return runs


async def _run_tiktok_variants(runs: list[tuple[str, list[str]]], *, run_id: str | None, keyword: str) -> None:
    """Chạy lần lượt các lượt; một lượt lỗi thì lượt kia vẫn chạy và job vẫn tính xong. Huỷ / hết proxy dừng ngay (lượt sau cũng
    sẽ hỏng); lỗi gửi Kafka (retryable) thì báo cho cả job thử lại - video đã gửi được bỏ qua ở lần sau. Lỗi hết thì báo lỗi."""
    failures: list[Exception] = []
    retry: CrawlJobRetryable | None = None
    paused: list[str] = []
    for label, spider_args in runs:
        # Tìm từ khoá đang nghỉ (IP bị phạt): khỏi mở tiến trình con, chạy tiếp phần hashtag.
        if spider_args[2] == TIKTOK_KEYWORD_SPIDER and search_pause.is_paused():
            paused.append(label)
            logger.info("tiktok_variant_paused", keyword=keyword, variant=label)
            continue
        returncode = await run_subprocess(spider_args, run_id=run_id, platform="tiktok")
        try:
            raise_for_returncode(returncode, f"tiktok crawl keyword={keyword} {label}")
        except TikTokSearchPaused:
            paused.append(label)
        except CrawlJobRetryable as exc:
            retry = exc
        except CrawlJobFailed as exc:
            failures.append(exc)
            logger.warning("tiktok_variant_failed", keyword=keyword, variant=label, returncode=returncode)
    if retry is not None:
        raise retry
    if failures and len(failures) + len(paused) == len(runs):
        raise failures[0]
    if paused and len(paused) == len(runs):
        raise TikTokSearchPaused(f"tiktok crawl keyword={keyword}: search paused")
    logger.info(
        "tiktok_variants_finished",
        keyword=keyword,
        variants=[label for label, _ in runs],
        failed=len(failures),
        paused=len(paused),
    )


async def run_spider(request: dict[str, Any]) -> None:
    """Job tìm kiếm từ khoá/hashtag: kiểm tra request rồi chạy spider của nền tảng (Facebook, Threads, TikTok)."""
    platform = request.get("platform")

    # Một lần bấm Dừng bật bfs_drain:<platform> trong Redis (xem crawl_jobs.request_stop của
    # cinemark-api) chính là để các lượt crawl tìm ra qua BFS đã xếp hàng sau thứ nó huỷ không
    # cứ thế chạy tiếp từng cái một - chỉ request có bfs_depth mới bị drain (bfs_depth không
    # bao giờ được đặt trên request thật kích hoạt từ dashboard/cron), nên một lượt crawl xếp
    # hàng bằng tay cho từ khoá khác vẫn chạy bình thường kể cả khi drain đang bật.
    if request.get("bfs_depth") is not None and RedisCache().exists(f"bfs_drain:{platform}"):
        logger.info("bfs_request_skipped_drain", platform=platform, keyword=request.get("keyword"))
        raise CrawlJobSkipped("bfs drain")

    keyword = request.get("keyword")
    if not keyword:
        logger.warning("crawl_request_missing_keyword", request=request)
        raise CrawlJobFailed("crawl request missing keyword")

    if platform not in ALL_PLATFORMS:
        logger.warning("unsupported_platform", platform=platform, request=request)
        raise CrawlJobFailed(f"unsupported platform {platform}")

    # Threads không cào hashtag (2026-10-15): tag ít bài thì Threads trả bài ngẫu nhiên toàn cầu - đo 01-15/10 ~1% liên quan.
    # Chặn cả request đã xếp hàng trước khi cinemark-api/dashboard bỏ hashtag Threads.
    if platform == "threads" and str(keyword).strip().startswith("#"):
        logger.info("threads_hashtag_skipped", keyword=keyword, keyword_id=request.get("keyword_id"))
        raise CrawlJobSkipped("threads hashtag search disabled")

    run_id = request.get("run_id")
    cache = RedisCache()
    job_key = crawl_job_key(platform)
    if run_id:
        cache.set(
            job_key,
            {
                "run_id": run_id,
                "keyword": keyword,
                "keyword_id": request.get("keyword_id"),
                "started_at": int(time.time()),
            },
        )

    tiktok_runs: list[tuple[str, list[str]]] = []
    if platform == "tiktok":
        tiktok_runs = _tiktok_runs(str(keyword), request)
        args = tiktok_runs[0][1]
    else:
        args = [
            SCRAPY_BIN,
            "crawl",
            SPIDER_BY_PLATFORM[platform],
            "-a",
            f"query={keyword}",
            "-a",
            "include_entities=false",
        ]
        if request.get("keyword_id"):
            args += ["-a", f"keyword_id={request['keyword_id']}"]
        if request.get("max_pages"):
            args += ["-a", f"max_pages={request['max_pages']}"]
        # Tên phim cho bộ lọc lạc đề (spiders/keyword_filter.py) - bài nhắc tên phim được giữ dù không chứa đúng câu tìm.
        if request.get("match_terms"):
            args += ["-a", f"match_terms={json.dumps(request['match_terms'], ensure_ascii=False)}"]
        # Khoảng ngày chỉ có ở Facebook (Threads không có bộ lọc ngày đăng). Job có lane (bài mới / đào bài cũ) dựng
        # tham số riêng trong khối try bên dưới (_facebook_lane_args) - job đào có thể bị bỏ qua khi từ khoá hết việc.
        if platform == "facebook" and request.get("lane") not in LANES:
            if request.get("start_date"):
                args += ["-a", f"start_date={request['start_date']}"]
            if request.get("end_date"):
                args += ["-a", f"end_date={request['end_date']}"]
            if request.get("recent_post"):
                args += ["-a", "recent_post=true"]
            # recent_post không kèm khoảng ngày: một lượt duy nhất, mới nhất trước, sâu tới max_pages -
            # quét theo khoảng mặc định sẽ cắt nó thành các cửa sổ ngày và bỏ phí thứ tự "mới nhất".
            recent_only = request.get("recent_post") and not (request.get("start_date") or request.get("end_date"))
            args += ["-a", f"sweep_days={0 if recent_only else _sweep_days_for(request)}"]
        elif platform != "facebook":
            if request.get("recent_post"):
                args += ["-a", "recent=true"]  # Threads: tab "Gần đây"
            if request.get("start_date") or request.get("end_date"):
                logger.info(
                    "crawl_request_dates_dropped",
                    platform=platform,
                    keyword=keyword,
                    keyword_id=request.get("keyword_id"),
                    start_date=request.get("start_date"),
                    end_date=request.get("end_date"),
                )

    # Được publish_crawl_request của cinemark-api đặt cho mọi lượt chạy kích hoạt từ dashboard,
    # và cho các bước nhảy BFS đã được người vận hành duyệt (chip hashtag liên quan). Thứ gì
    # đang chạy cho nền tảng này là thứ nút Dừng trên dashboard huỷ (xem crawl_jobs.py).
    logger.info(
        "crawl_request_started", platform=platform, keyword=keyword, keyword_id=request.get("keyword_id"), run_id=run_id
    )
    try:
        # Hạn mức tìm kiếm mỗi tài khoản mỗi ngày (services/search_budget.py) - trước khi làm mới session, để tài khoản
        # hết hạn mức được cho nghỉ và bootstrap / làn chọn tài khoản khác. Chạy theo làn (services/lanes.py): job dùng
        # đúng tài khoản của làn (+ proxy ghim của nó), truyền thẳng cho spider thay vì con trỏ active chung.
        fb_account = None
        if platform == "facebook":
            lane = request.get("lane") if request.get("lane") in LANES else None
            if lane:
                args += await asyncio.to_thread(_facebook_lane_args, request)
            ok, fb_account = await _facebook_search_account(lane)
            if not ok:
                raise CrawlJobSkipped("facebook daily search cap reached for every account")
            if lane and not await asyncio.to_thread(search_budget.share_available, lane, None, fb_account):
                raise CrawlJobSkipped(f"facebook {lane} share used up for today")
            if fb_account:
                args += ["-a", f"account={fb_account}"]
        if platform == "facebook" and not await ensure_facebook_session(fb_account, run_id=run_id, platform=platform):
            raise CrawlJobFailed("facebook session refresh failed before search crawl")
        if platform == "threads" and not await ensure_threads_session(run_id=run_id, platform=platform):
            raise CrawlJobFailed("threads session refresh failed before search crawl")
        if platform == "tiktok":
            await _run_tiktok_variants(tiktok_runs, run_id=run_id, keyword=str(keyword))
        else:
            returncode = await run_subprocess(args, run_id=run_id, platform=platform)
            raise_for_returncode(returncode, f"{platform} crawl keyword={keyword}")
        if platform == "facebook":
            await asyncio.to_thread(search_budget.record_search, None, fb_account)
        logger.info("crawl_request_finished", platform=platform, keyword=keyword)
    finally:
        if run_id:
            cache.delete(job_key)
            cache.delete(CRAWL_JOB_CANCEL_KEY_TMPL.format(run_id=run_id))
