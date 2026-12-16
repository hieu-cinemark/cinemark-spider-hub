"""
Spider comment TikTok qua curl_cffi — cùng kiến trúc với tiktok_hashtag_search: tạo một
danh tính khách synthetic mới, ký từng request ở local (X-Gnarly + X-Dynosaur), phân trang
/api/comment/list/.

TRẠNG THÁI (2026-09-18): đường trình duyệt Patchright đã được thay sau khi một lần A/B thực
tế cho thấy:
  - comment/list chỉ có Gnarly → HTTP 200 + body rỗng (kể cả với danh tính lấy được
    item_list hashtag thành công).
  - Cùng request + get_X_Dynosaur tính ở local (signature/dynosaur.py) → comment thật, ổn
    định qua 5 danh tính mới / 2 video / phân trang.

Từ 2026-10-13 mọi request của TikTokClient đều mang X-Gnarly + X-Dynosaur 5.3.2, ký theo
đúng thứ tự của trình duyệt (xem docstring TikTokClient._request) - không còn cờ riêng cho
comment.

Không xoay platform_accounts và không ghim proxy cố định — mỗi lần thử là một
TikTokCommentClient(synthetic=True) mới, giống hashtag_search. Body HTTP rỗng raise
TikTokBlockedError và thử lại với danh tính mới; cạn pool proxy thì thoát
PROXY_EXHAUSTED_EXIT_CODE để consumer xếp hàng lại.

Hai lỗ hổng về độ đầy đủ được vá ngày 2026-09-25 (người dùng báo "không đủ comment"):
  - max_pages mặc định từng là 5 * count=20 = trần cứng 100 comment, chạm tới bất kể has_more,
    và lời gọi tiến trình con của crawl_request_consumer.py không bao giờ ghi đè cái nào -
    mọi lượt chạy production đều từng chạm đúng trần này với bất kỳ video nào có >100
    comment cấp một. Nâng lên MAX_TOP_LEVEL_PAGES (50 trang x DEFAULT_COUNT=50 = tối đa 2500
    comment cấp một mỗi video từ 12/11/2026); vẫn có giới hạn (không vô điều kiện
    "cho tới khi has_more là false") để một video viral không chiếm hết pool proxy/tài
    khoản dùng chung.
  - Reply hoàn toàn chưa bao giờ được lấy - list_replies() của client.py đã có và đã được
    xác nhận chạy thực tế (2026-09-18, xem docstring của nó) nhưng không chỗ nào ở đây gọi
    nó. Mọi comment cấp một mà extract_comment tìm thấy đều mang reply_count
    (reply_comment_total thô); giờ được phân trang theo từng comment qua _fetch_replies bên
    dưới, cùng hợp đồng has_more/cursor như cấp một, giới hạn ở
    MAX_REPLY_PAGES_PER_COMMENT.

Chạy:
    scrapy crawl tiktok_comments -a video_id="7670822924022074645" \
        -a video_url="https://www.tiktok.com/@user/video/7670822924022074645"
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator
from typing import Any, ClassVar

import scrapy

from social_crawler.clients.kafka import RAW_COMMENTS_TOPIC, KafkaPublisher
from social_crawler.clients.redis import RedisCache, enable_dedupe_cache
from social_crawler.constants.tiktok import PROXY_EXHAUSTED_EXIT_CODE, SEEN_COMMENTS_KEY
from social_crawler.core.logger import get_logger
from social_crawler.db.proxy_settings import SettingsUnavailable, get_setting
from social_crawler.runtime import pool
from social_crawler.spiders.common.error_alerts import note_transient_error
from social_crawler.spiders.tiktok.client import TikTokBlockedError, TikTokNetworkError, TikTokRateLimitedError
from social_crawler.spiders.tiktok.comment_client import TikTokCommentClient
from social_crawler.spiders.tiktok.features.comments.extract import extract_comments
from social_crawler.spiders.tiktok.items import TikTokCommentItem

logger = get_logger(__name__)

# Cùng lý do như hashtag_search: mỗi lần thử là một lần rút synthetic độc lập (danh tính mới
# + lease proxy mới), không phải xoay platform_accounts. Số lần thử là
# tiktok_comments_max_attempts trong proxy_settings của dashboard (mặc định 8).
# Số comment cấp một mỗi trang. comment/list nhận tới 50 (đo 12/11/2026 qua khách synthetic: count=20 -> 15 comment,
# count=50 -> 41 comment trên cùng video), nên ít lượt gọi hơn hẳn cho cùng số comment.
DEFAULT_COUNT = 50
# comment/list/reply giữ 20 mỗi trang - cỡ trang mà trình duyệt dùng và đã xác nhận chạy (2026-09-18).
REPLY_COUNT = 20
# Nâng từ 5 (2026-09-25) - đó là trần 100 comment âm thầm chạm tới ở mọi video có nhiều
# comment cấp một hơn vậy, bất kể has_more, vì crawl_request_consumer.py không bao giờ ghi đè
# mặc định này. Vẫn có giới hạn, không vô điều kiện "lặp cho tới khi has_more là false" - một
# video viral có hàng chục nghìn comment không được giữ chân pool proxy/tài khoản dùng chung
# nhỏ của nền tảng này vô thời hạn.
MAX_TOP_LEVEL_PAGES = 50
# Số trang reply cho mỗi comment cấp một có reply - cùng lý do như trên, đặt nhỏ hơn vì nó
# nhân lên theo số comment cấp một thực sự có reply (reply_count > 0), không phải chi phí cố
# định theo video.
MAX_REPLY_PAGES_PER_COMMENT = 10
# 16/11/2026: comment/list/reply có lúc trả body rỗng cho khách synthetic trong khi comment/list vẫn chạy. Trước đây lỗi đó
# làm lại CẢ video bằng danh tính mới (đọc lại mọi comment cấp một) rồi hỏng job sau tiktok_comments_max_attempts lần - mất
# luôn comment cấp một đã có. Giờ reply bị chặn chỉ thử lại một lần với danh tính mới cho comment đó, vẫn chặn thì bỏ reply
# của comment đó; REPLY_BLOCK_LIMIT lần như vậy trong một video thì thôi đọc reply của video.
REPLY_BLOCK_LIMIT = 3
# Đọc theo đoạn (segmented): sau lượt đọc đầu, mỗi đoạn dùng danh tính + proxy mới và bắt đầu ở cursor xa hơn
# SEGMENT_SKIP_PAGES trang so với chỗ đoạn trước dừng, để lấy phần TikTok không trả ở lượt đầu (cùng ý tưởng với data-miner:
# độ phủ từ ~41% lên ~70%). Số đoạn tối đa là tiktok_comment_max_segments trong proxy_settings (0 = tắt).
SEGMENT_SKIP_PAGES = 4
# Dừng khi có chừng này đoạn liên tiếp không thêm được comment cấp một nào mới.
MAX_EMPTY_SEGMENTS_IN_A_ROW = 1
# Chỉ đọc thêm đoạn khi đã lấy được ít hơn chừng này phần trăm `total` TikTok báo (total gồm cả comment cấp một lẫn reply -
# đo 2026-12 trên một video thật: total=15 = 14 cấp một + 1 reply, xem _collected_count). Gần đủ rồi thì không tốn thêm proxy.
SEGMENT_MIN_GAP_PERCENT = 90


class TikTokCommentsSpider(scrapy.Spider):
    """Spider `tiktok_comments`: cào bình luận cấp một và reply của một video qua `/api/comment/list/` (+ `/reply/`),
    ký ở local với danh tính khách synthetic, gửi lên Kafka `raw_comments`. Tham số `-a`: `video_id` và `video_url`
    (bắt buộc), `max_pages` (mặc định 50), `count` (50), `dedupe`."""

    name = "tiktok_comments"

    # Không bao giờ đi qua downloader của Scrapy — curl_cffi ký trực tiếp.
    custom_settings: ClassVar[dict[str, Any]] = {"ROBOTSTXT_OBEY": False}

    def __init__(
        self,
        video_id: str | None = None,
        video_url: str | None = None,
        max_pages: int = MAX_TOP_LEVEL_PAGES,
        count: int = DEFAULT_COUNT,
        dedupe: str = "true",
        *args,
        **kwargs,
    ):
        """Khởi tạo `TikTokCommentsSpider`."""
        super().__init__(*args, **kwargs)
        self.video_id = video_id
        self.video_url = video_url
        self.max_pages = int(max_pages)
        self.count = int(count)
        self.dedupe_enabled = str(dedupe).lower() not in ("false", "0", "no")
        self._cache: RedisCache | None = None
        self._kafka = KafkaPublisher()
        self._new_count = 0
        self._pages_fetched = 0
        self._reply_blocks = 0
        self._replies_skipped = 0
        # Trạng thái đọc theo đoạn - đặt lại ở đầu mỗi lần thử (_reset_run_state).
        self._run_comment_ids: set[str] = set()
        self._run_reply_ids: set[str] = set()
        self._reported_total = 0
        self._segments_run = 0
        self._walk_end_cursor = 0
        self._walk_new_comments = 0
        self._walk_pages = 0
        self._walk_hit_page_limit = False
        # Chế độ Android (proxy_settings.tiktok_comments_android_mode): _android_active là quyết định của lần thử hiện tại;
        # _android_failed một khi bật thì cả job (mọi lần thử, mọi đoạn, mọi lần mở lại client cho reply) dùng đường web.
        self._android_active = False
        self._android_failed = False
        # Các cảnh báo "thiếu cấu hình" chỉ log một lần cho cả job (không lặp lại ở mỗi lần thử).
        self._warned_events: set[str] = set()

    async def start(self):
        """Điểm vào async của Scrapy: thử tới `tiktok_comments_max_attempts` lần với danh tính mới khi bình luận cấp
        một bị chặn; hết proxy hoặc lỗi mạng thì thoát `PROXY_EXHAUSTED_EXIT_CODE` để job được xếp lại; reply bị
        chặn chỉ bỏ riêng bình luận đó (xem `_replies_isolated`)."""
        if not self.video_id or not self.video_url:
            logger.error(
                "missing_video_id_or_url",
                hint='scrapy crawl tiktok_comments -a video_id="<a video id>" -a video_url="<its permalink>"',
            )
            return

        await self._kafka.start()
        if self.dedupe_enabled:
            self._cache = enable_dedupe_cache(logger)

        try:
            try:
                max_attempts = int(get_setting("tiktok_comments_max_attempts"))
                for attempt in range(1, max_attempts + 1):
                    try:
                        async for item in self._crawl_with_fresh_identity():
                            yield item
                        break
                    except TikTokBlockedError as exc:
                        if attempt < max_attempts:
                            logger.warning(
                                "blocked_retrying_with_different_account",
                                attempt=attempt,
                                max_attempts=max_attempts,
                                video_id=self.video_id,
                                error=exc,
                            )
                            continue
                        logger.error(
                            "blocked",
                            telegram=True,
                            video_id=self.video_id,
                            error=exc,
                            hint="Mọi danh tính synthetic đều nhận comment/list rỗng.",
                        )
                        sys.exit(1)
                    except pool.ProxyPoolExhaustedError as exc:
                        logger.error("tiktok_proxy_pool_exhausted", telegram=True, error=exc)
                        await self._kafka.stop()
                        sys.exit(PROXY_EXHAUSTED_EXIT_CODE)
            except TikTokRateLimitedError as exc:
                logger.error("rate_limited", telegram=True, error=exc, video_id=self.video_id)
                note_transient_error("tiktok", "rate_limited", self._cache)
            except TikTokNetworkError as exc:
                if isinstance(exc.__cause__, pool.NoProxyLeaseError):
                    # Lane không có cổng trống: xếp lại job, không báo Telegram.
                    logger.info("tiktok_lane_no_port_requeue", error=exc, video_id=self.video_id)
                    await self._kafka.stop()
                    sys.exit(PROXY_EXHAUSTED_EXIT_CODE)
                logger.error(
                    "network_error",
                    telegram=True,
                    error=exc,
                    video_id=self.video_id,
                    hint="Lỗi proxy/mạng trên client bình luận synthetic - không phải lỗi chữ ký Dynosaur.",
                )
                note_transient_error("tiktok", "network_error", self._cache)
                # Mọi lần thử lại đều không nhận được response HTTP nào (xem docstring của
                # TikTokNetworkError) - vấn đề proxy/kết nối, không phải danh tính chết, nên phải thoát theo
                # cùng cách như pool.ProxyPoolExhaustedError (PROXY_EXHAUSTED_EXIT_CODE) thay vì rơi xuống
                # phần hoàn thành "crawl_finished" bình thường bên dưới. Đã xảy ra thật (2026-09-21): trước
                # khi có phần này, một proxy tồi giữa lúc tạo danh tính khiến crawl_request_consumer.py commit
                # job là "xong" với 0 comment thay vì xếp hàng lại - đúng kiểu "thành công lặng lẽ" mà mã
                # thoát này sinh ra để ngăn (xem docstring của pool.ProxyPoolExhaustedError).
                await self._kafka.stop()
                sys.exit(PROXY_EXHAUSTED_EXIT_CODE)
        finally:
            await self._kafka.stop()

        logger.info(
            "tiktok_comments_coverage",
            video_id=self.video_id,
            collected=self._collected_count(),
            top_level=len(self._run_comment_ids),
            replies=len(self._run_reply_ids),
            reported_total=self._reported_total,
            coverage_percent=self._coverage_percent(),
            segments=self._segments_run,
        )
        logger.info(
            "crawl_finished",
            telegram=True,
            video_id=self.video_id,
            pages=self._pages_fetched,
            new_comments=self._new_count,
            replies_skipped=self._replies_skipped,
        )

    def _reset_run_state(self) -> None:
        """Xoá trạng thái đếm của một lần thử (mỗi lần thử bắt đầu lại từ danh tính mới)."""
        self._pages_fetched = 0
        self._run_comment_ids = set()
        self._run_reply_ids = set()
        self._reported_total = 0
        self._segments_run = 0
        self._walk_end_cursor = 0
        self._walk_new_comments = 0
        self._walk_pages = 0
        self._walk_hit_page_limit = False

    def _collected_count(self) -> int:
        """Số comment đã lấy theo cách TikTok đếm `total`: comment cấp một + reply (đo 2026-12: total=15 với 14 cấp một và
        tổng reply_comment_total = 1)."""
        return len(self._run_comment_ids) + len(self._run_reply_ids)

    def _coverage_percent(self) -> float | None:
        """Tỉ lệ comment đã lấy / tổng TikTok báo; None khi TikTok không báo tổng."""
        if self._reported_total <= 0:
            return None
        return round(self._collected_count() * 100 / self._reported_total, 1)

    def _has_clear_gap(self) -> bool:
        """Có khoảng thiếu rõ ràng: TikTok báo tổng và ta mới lấy dưới SEGMENT_MIN_GAP_PERCENT% của nó.

        Returns:
            `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
        """
        if self._reported_total <= 0:
            return False
        return self._collected_count() * 100 < self._reported_total * SEGMENT_MIN_GAP_PERCENT

    @staticmethod
    def _is_android_soft_block(data: dict) -> bool:
        """Trang đầu không có comment: có dấu hiệu bị chặn mềm (response thiếu status_code/comments, hoặc total > 0).

        Returns:
            `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
        """
        if "status_code" not in data or "comments" not in data:
            return True
        try:
            total = int(data.get("total") or 0)
        except TypeError, ValueError:
            total = 0
        return total > 0

    def _note_reported_total(self, data: dict) -> None:
        """Nhớ số `total` lớn nhất TikTok báo trong response comment/list của video này."""
        try:
            total = int(data.get("total"))
        except TypeError, ValueError:
            return
        self._reported_total = max(self._reported_total, total)

    @staticmethod
    def _parse_cursor(value: object) -> int | None:
        """Cursor TikTok trả về dạng số nguyên; không đọc được thì None."""
        if value is None:
            return None
        try:
            return int(value)
        except TypeError, ValueError:
            return None

    def _first_time(self, event: str) -> bool:
        """True đúng một lần cho mỗi `event` trong một job - để cảnh báo thiếu cấu hình không lặp ở mỗi lần thử.

        Args:
            event: Sự kiện cần xử lý.
        """
        if event in self._warned_events:
            return False
        self._warned_events.add(event)
        return True

    def _read_max_segments(self) -> int:
        """Số đoạn đọc thêm tối đa. Khoá chưa có (cinemark-api bản cũ) thì coi như 0 - tắt, hành vi như trước."""
        try:
            return max(0, int(get_setting("tiktok_comment_max_segments")))
        except (SettingsUnavailable, TypeError, ValueError) as exc:
            if self._first_time("tiktok_comment_segments_setting_missing"):
                logger.warning("tiktok_comment_segments_setting_missing", video_id=self.video_id, error=exc)
            return 0

    def _read_android_mode(self) -> bool:
        """Chế độ Android bật/tắt trong proxy_settings. Khoá chưa có hoặc giá trị lạ thì coi như tắt (hành vi cũ)."""
        if self._android_failed:
            return False
        try:
            return bool(get_setting("tiktok_comments_android_mode"))
        except (SettingsUnavailable, TypeError, ValueError) as exc:
            if self._first_time("tiktok_comments_android_setting_missing"):
                logger.warning("tiktok_comments_android_setting_missing", video_id=self.video_id, error=exc)
            return False

    async def _open_client(self) -> TikTokCommentClient:
        """Danh tính khách synthetic mới (kèm lease proxy mới). Chế độ Android: không cần warm_session; đường web: warm_session
        để có msToken."""
        client = await asyncio.to_thread(
            TikTokCommentClient,
            redis_cache=self._cache,
            synthetic=True,
            android=self._android_active,
        )
        if not self._android_active:
            await asyncio.to_thread(client.warm_session)
        return client

    async def _crawl_with_fresh_identity(self) -> AsyncIterator[TikTokCommentItem]:
        """Một lần thử: tạo khách synthetic, phân trang comment/list tới max_pages hoặc has_more=false, rồi (nếu bật) đọc
        thêm các đoạn với danh tính mới. Raise TikTokBlockedError khi body rỗng ở lượt đầu để start() tạo lại danh tính;
        đoạn thêm bị lỗi thì chỉ dừng đọc đoạn, giữ nguyên comment đã lấy."""
        self._reset_run_state()
        max_segments = self._read_max_segments()
        self._android_active = self._read_android_mode()

        client = await self._open_client()
        logger.info(
            "tiktok_comments_attempt",
            device_id=client._device_id,
            video_id=self.video_id,
            synthetic=True,
            android=self._android_active,
        )

        try:
            async for item in self._walk_top_level(client, start_cursor=0, segment_index=0, page_limit=self.max_pages):
                yield item
        except TikTokBlockedError as exc:
            # Android bị chặn ngay trang đầu (403, body rỗng, status_code khác 0, trang đầu rỗng bất thường) khi chưa lấy được
            # comment nào: chuyển cả job sang đường web (có warm_session) rồi đọc lại từ đầu.
            if not self._android_active:
                raise
            if self._run_comment_ids:
                # Đã có comment rồi mới bị chặn: raise để start() thử lại, nhưng lần thử sau phải đi đường web.
                self._android_failed = True
                raise
            logger.warning("tiktok_comments_android_fallback", video_id=self.video_id, error=exc)
            self._android_failed = True
            self._android_active = False
            client = await self._open_client()
            async for item in self._walk_top_level(client, start_cursor=0, segment_index=0, page_limit=self.max_pages):
                yield item

        if max_segments <= 0:
            return

        # Lượt đầu dừng vì chạm max_pages (còn has_more) thì video còn dài, đoạn thêm chỉ nhảy cóc qua phần chưa đọc - bỏ.
        if self._walk_hit_page_limit:
            logger.info("tiktok_comment_segments_skipped", video_id=self.video_id, reason="page_limit")
            return

        # Tổng số trang của mọi đoạn cộng lại không vượt max_pages (ngoài lượt đầu).
        pages_left = self.max_pages
        next_start = self._walk_end_cursor + self.count * SEGMENT_SKIP_PAGES
        empty_in_a_row = 0
        for segment_index in range(1, max_segments + 1):
            if not self._has_clear_gap():
                logger.info(
                    "tiktok_comment_segments_skipped",
                    video_id=self.video_id,
                    reason="no_gap",
                    collected=self._collected_count(),
                    reported_total=self._reported_total,
                )
                break
            if pages_left <= 0 or empty_in_a_row >= MAX_EMPTY_SEGMENTS_IN_A_ROW:
                break

            # Đặt trước khi mở client để lease hỏng vẫn được tính là một đoạn đã thử.
            self._segments_run = segment_index
            try:
                segment_client = await self._open_client()
                async for item in self._walk_top_level(
                    segment_client,
                    start_cursor=next_start,
                    segment_index=segment_index,
                    page_limit=pages_left,
                ):
                    yield item
            except (
                TikTokBlockedError,
                TikTokRateLimitedError,
                TikTokNetworkError,
                pool.ProxyPoolExhaustedError,
            ) as exc:
                # Comment của các lượt trước đã lên Kafka rồi - dừng đọc đoạn và kết thúc bình thường (kể cả khi lane không còn
                # cổng proxy trống: không thoát PROXY_EXHAUSTED_EXIT_CODE vì sẽ làm lại cả video).
                logger.warning(
                    "tiktok_comment_segment_failed",
                    video_id=self.video_id,
                    segment=segment_index,
                    collected=self._collected_count(),
                    error=exc,
                )
                break

            pages_left -= self._walk_pages
            logger.info(
                "tiktok_comment_segment_done",
                video_id=self.video_id,
                segment=segment_index,
                start_cursor=next_start,
                new_comments=self._walk_new_comments,
                collected=self._collected_count(),
                reported_total=self._reported_total,
            )
            if self._walk_new_comments == 0:
                empty_in_a_row += 1
            else:
                empty_in_a_row = 0
            # Đoạn kế tiếp bắt đầu xa hơn chỗ đoạn này dừng (đoạn rỗng thì end = start nên vẫn tiến lên).
            next_start = self._walk_end_cursor + self.count * SEGMENT_SKIP_PAGES

    async def _walk_top_level(
        self,
        client: TikTokCommentClient,
        *,
        start_cursor: int,
        segment_index: int,
        page_limit: int,
    ) -> AsyncIterator[TikTokCommentItem]:
        """Phân trang comment cấp một từ `start_cursor` tới `page_limit` trang hoặc has_more=false. Comment đã thấy trong lượt chạy
        này (đoạn trước) bị bỏ qua, kể cả reply của nó. Kết quả phụ: self._walk_end_cursor (cursor xa nhất đã đi tới) và
        self._walk_new_comments (số comment cấp một mới của lượt này)."""
        cursor = start_cursor
        self._walk_end_cursor = start_cursor
        self._walk_new_comments = 0
        self._walk_pages = 0
        self._walk_hit_page_limit = False

        for page_idx in range(1, page_limit + 1):
            data = await asyncio.to_thread(
                client.list_comments,
                self.video_id,
                cursor=cursor,
                count=self.count,
                video_url=self.video_url,
            )
            self._pages_fetched += 1
            self._walk_pages += 1
            self._note_reported_total(data)
            comments = extract_comments(data)
            status_code = data.get("status_code")
            logger.info(
                "comment_page_fetched",
                page=page_idx,
                segment=segment_index,
                cursor=cursor,
                data=data,
                comments=len(comments),
                has_more=data.get("has_more"),
                status_code=status_code,
            )

            # status khác 0 mà trang đầu không có comment thường nghĩa là bị chặn mềm / lọc theo vùng,
            # không phải video thật sự không có comment.
            if page_idx == 1 and not comments and status_code not in (0, None):
                raise TikTokBlockedError(f"comment/list status_code={status_code} with zero comments on page 1")

            # Chế độ Android: trang đầu status_code 0 mà không có comment trong khi total > 0, hoặc response thiếu hẳn
            # status_code/comments, là chặn mềm - không được coi là "video không có comment".
            if page_idx == 1 and not comments and self._android_active and self._is_android_soft_block(data):
                raise TikTokBlockedError(
                    f"Android comment/list returned an empty first page (total={data.get('total')})"
                )

            for comment in comments:
                comment_id = comment["comment_id"]
                if comment_id in self._run_comment_ids:
                    continue
                self._run_comment_ids.add(comment_id)
                self._walk_new_comments += 1

                async for item in self._publish_comment(comment):
                    yield item
                if comment.get("reply_count"):
                    if self._reply_blocks >= REPLY_BLOCK_LIMIT:
                        self._replies_skipped += 1
                        continue
                    async for item in self._replies_isolated(client, comment):
                        yield item

            next_cursor = self._parse_cursor(data.get("cursor"))
            if next_cursor is not None and next_cursor > self._walk_end_cursor:
                self._walk_end_cursor = next_cursor

            # status_code 0 + comment rỗng ở trang 1 là video thật sự không có comment (hoặc bị lọc),
            # không phải bị chặn — dừng gọn gàng.
            if page_idx == 1 and not comments and not data.get("has_more"):
                break

            if not data.get("has_more"):
                break
            if next_cursor is None or next_cursor == cursor:
                break
            cursor = next_cursor
        else:
            # Hết số trang cho phép mà TikTok vẫn báo còn comment.
            self._walk_hit_page_limit = True

    async def _publish_comment(self, comment: dict) -> AsyncIterator[TikTokCommentItem]:
        """Phát hành bình luận."""
        comment_id = comment["comment_id"]
        if self._cache and self._cache.sadd(SEEN_COMMENTS_KEY, comment_id) == 0:
            return
        published = await self._kafka.publish(
            topic=RAW_COMMENTS_TOPIC,
            key=f"tiktok:{comment_id}",
            value={
                "platform": "tiktok",
                "post_id": self.video_id,
                "video_id": self.video_id,
                **comment,
            },
        )
        if not published:
            # Chưa tới Kafka: gỡ dấu "đã thấy" để lượt crawl sau thử lại, giống spider bài viết.
            if self._cache:
                self._cache.srem(SEEN_COMMENTS_KEY, comment_id)
            return
        self._new_count += 1
        yield TikTokCommentItem(video_id=self.video_id, **comment)

    async def _replies_isolated(self, client: TikTokCommentClient, parent: dict) -> AsyncIterator[TikTokCommentItem]:
        """Reply của một comment; bị chặn thì thử lại một lần với danh tính synthetic mới, vẫn chặn thì bỏ qua (xem
        REPLY_BLOCK_LIMIT). Reply đã gửi trước lúc bị chặn vẫn giữ - _publish_comment chống trùng nên đọc lại không gửi đôi."""
        for attempt in range(2):
            try:
                async for item in self._fetch_replies(client, parent):
                    yield item
                return
            except TikTokBlockedError as exc:
                if attempt == 0:
                    # Android: thử lại trên client hiện tại - mở client mới là lease proxy mới, đổi IP của cổng lane ngay dưới
                    # chân client đang đọc comment cấp một. Đường web giữ nguyên: danh tính mới cho riêng comment này.
                    if not self._android_active:
                        client = await self._open_client()
                    continue
                self._reply_blocks += 1
                self._replies_skipped += 1
                logger.warning(
                    "tiktok_replies_blocked",
                    video_id=self.video_id,
                    parent_comment_id=parent["comment_id"],
                    blocks=self._reply_blocks,
                    giving_up_on_video=self._reply_blocks >= REPLY_BLOCK_LIMIT,
                    error=exc,
                )

    async def _fetch_replies(self, client: TikTokCommentClient, parent: dict) -> AsyncIterator[TikTokCommentItem]:
        """Phân trang mọi reply dưới một comment cấp một - cùng hợp đồng cursor/has_more như vòng
        cấp một ở trên, chỉ là giới hạn ở MAX_REPLY_PAGES_PER_COMMENT thay vì MAX_TOP_LEVEL_PAGES.
        Không bắt TikTokBlockedError - _replies_isolated xử lý (thử danh tính mới cho riêng comment này, không làm lại cả
        video)."""
        parent_id = parent["comment_id"]
        cursor = 0
        for _ in range(MAX_REPLY_PAGES_PER_COMMENT):
            data = await asyncio.to_thread(
                client.list_replies,
                comment_id=parent_id,
                item_id=self.video_id,
                cursor=cursor,
                count=REPLY_COUNT,
                video_url=self.video_url,
            )
            replies = extract_comments(data, parent_comment_id=parent_id)
            logger.info(
                "reply_page_fetched",
                parent_comment_id=parent_id,
                data=replies,
                cursor=cursor,
                replies=len(replies),
                has_more=data.get("has_more"),
            )
            for reply in replies:
                self._run_reply_ids.add(reply["comment_id"])
                async for item in self._publish_comment(reply):
                    yield item

            if not data.get("has_more"):
                break
            next_cursor = data.get("cursor")
            if next_cursor is None or str(next_cursor) == str(cursor):
                break
            try:
                cursor = int(next_cursor)
            except TypeError, ValueError:
                break
