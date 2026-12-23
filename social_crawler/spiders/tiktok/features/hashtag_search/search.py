"""
Spider tìm kiếm hashtag TikTok không bao giờ mở trình duyệt: gọi thẳng
/api/challenge/item_list/ qua curl_cffi (giả dấu vân tay TLS của Chrome), ký mọi request
ở local bằng một X-Gnarly mới tính (xem signature/gnarly.py). Giống
social_crawler.spiders.threads.features.search.search - xem docstring của module đó và
docstring module của client.py để biết đầy đủ lý do.

Chạy như một danh tính khách synthetic mới (TikTokHashtagClient(synthetic=True)) - hoàn toàn
không có dòng platform_accounts nào, xem docstring của client.py cho cơ chế. Cách này thay
thế một thiết kế xoay platform_accounts hoá ra gây hại ở đây: TikTok theo dõi tín hiệu lạm
dụng theo device_id, và một pool nhỏ tài khoản dùng lại cho nhiều lượt crawl cả ngày cuối
cùng đều cần một header X-Dynosaur thật (chỉ JS trình duyệt tính được, không có bản cài đặt
local nào chạy được) dù bản thân request không có gì sai. Đã xác nhận bằng A/B test trực
tiếp thực tế (2026-09-17): ba tài khoản sống lâu khác nhau, ba proxy khác nhau (kể cả hai
proxy chưa từng dùng cho TikTok trước hôm đó), đều nhận response rỗng với một X-Gnarly hoàn
toàn hợp lệ, vừa cấp - trong khi một bộ device_id/odinId/cookie synthetic sinh ra trong
cùng vài phút, trên đúng các proxy đó, chạy ngay lần đầu, mọi lần, không cần X-Dynosaur. Vậy
"chế độ khách đã chết" (kết luận trước đây ở đây) thực ra là "đúng vài danh tính dùng lại
này đã chết" - tạo cái mới cho mỗi lượt crawl né được cả loại lỗi đó thay vì phải quản lý
nó.

Dấu vết điều tra trước đó, đã bị phần trên thay thế nhưng giữ lại để làm bối cảnh: đã thử
một biến thể trình duyệt thật cho đường đã đăng nhập - nó có lấy được nhiều kết quả hơn đáng
kể cho mỗi hashtag khi JS của TikTok ký request, nhưng phân trang qua vài trang đầu phụ
thuộc vào trạng thái SPA nội bộ của TikTok tiến lên, thứ mà cuộn/tải lại từ bên ngoài không
điều khiển được ổn định - kết quả nhiễu hơn 2-5 lần và thường không hơn gì đường khách. Một
project bên thứ ba độc lập (TIKTOK-API.md của github.com/caixax/opentok) đâm vào thứ trông
như cùng bức tường "chỉ qua trình duyệt" và kết luận X-Dynosaur là bắt buộc tuyệt đối -
đúng với danh tính *dùng lại* (khớp phát hiện của project này ở trên), không đúng với danh
tính mới.

Khác Facebook/Threads, phân trang ở đây là cặp cursor/hasMore riêng của TikTok (không phải
page_info GraphQL), và không có query string - tên hashtag được phân giải một lần thành
challenge_id dạng số qua resolve_hashtag(), rồi mọi trang sau đó được lấy theo id đó.

Chạy:
    scrapy crawl tiktok_hashtag_search -a hashtag="holinhtrangsi"

Truyền -a dedupe=false để tắt khử trùng giữa các lượt chạy - mặc định bật mỗi khi kết nối
được Redis, lặng lẽ quay về chỉ khử trùng trong lượt chạy nếu không.

Hai việc spider này tự làm, ngoài việc crawl đúng hashtag được yêu cầu:

  - Thử lại với danh tính mới khi gặp TikTokBlockedError: vì mỗi lần thử vốn đã tạo một
    danh tính synthetic hoàn toàn mới (xem docstring của client.py), TikTokBlockedError ở
    đây nghĩa là lần rút này xui (proxy chập chờn, đua với thứ khác trên cùng IP), không
    phải vấn đề hệ thống - nên thay vì bỏ cuộc luôn, nó phân giải lại và chạy lại một lần
    với client mới. Video đã publish không bị publish lại ở lần thử lại (khử trùng
    SEEN_POSTS_KEY chặn chúng như mọi lần lặp khác), nên chi phí duy nhất của một lần thử
    lại thừa là thêm một lượt resolve_hashtag. Lỗi giới hạn rate/mạng không được xử lý như
    vậy - cả hai đều được ghi rõ là không phải vấn đề danh tính, nên danh tính mới cũng
    không giúp gì.

  - Hashtag liên quan để duyệt trên dashboard: các tag xuất hiện cùng (xem
    extract.top_related_hashtags) được lưu trong Redis dưới RELATED_HASHTAGS_KEY_TMPL khi
    lượt crawl có keyword_id, để người vận hành duyệt một bước nhảy BFS từ bảng từ khoá.
    Spider này không bao giờ tự xếp hàng lượt crawl tiếp theo.
"""

from __future__ import annotations

import asyncio
import sys
from collections import Counter
from collections.abc import AsyncIterator
from typing import Any, ClassVar

import scrapy

from social_crawler.clients.ai import classify_hashtag_relevance
from social_crawler.clients.kafka import RAW_POSTS_TOPIC, KafkaPublisher
from social_crawler.clients.redis import RedisCache, enable_dedupe_cache
from social_crawler.constants.tiktok import (
    BFS_MAX_DEPTH,
    BFS_MAX_HASHTAGS_PER_RUN,
    BFS_MAX_PAGES,
    MAX_CONSECUTIVE_EMPTY_NEW_PAGES,
    PROBE_MIN_PAGES,
    PROXY_EXHAUSTED_EXIT_CODE,
    RELATED_HASHTAGS_KEY_TMPL,
    RELATED_HASHTAGS_TTL_SECONDS,
    SEEN_HASHTAGS_KEY,
    SEEN_POSTS_KEY,
)
from social_crawler.core.logger import get_logger
from social_crawler.db.proxy_settings import get_setting, get_setting_or
from social_crawler.runtime import pool
from social_crawler.spiders.common.error_alerts import note_transient_error
from social_crawler.spiders.common.post_log import log_crawled_post
from social_crawler.spiders.tiktok.client import TikTokBlockedError, TikTokNetworkError, TikTokRateLimitedError

# Số lần thử bằng TÀI KHOẢN ĐĂNG NHẬP trước khi chuyển sang danh tính khách. Đo thật 16/12/2026: một lần
# "rỗng" bằng tài khoản hầu như luôn là danh tính đã cũ, và mỗi lần thử đều tạo danh tính mới (xem
# _crawl_with_best_identity), nên 2 lần là đủ để phân biệt "danh tính cũ" với "tài khoản hỏng thật".
ACCOUNT_ATTEMPTS = 2
from social_crawler.spiders.tiktok.features.hashtag_search.extract import (
    extract_response,
    top_related_hashtags,
    update_related_hashtag_counts,
)
from social_crawler.spiders.tiktok.features.hashtag_search.probe import ProbeBudget, probe_past_end
from social_crawler.spiders.tiktok.hashtag_client import TikTokHashtagClient
from social_crawler.spiders.tiktok.items import TikTokVideoItem

logger = get_logger(__name__)

# Tổng số lần thử qua mọi danh tính synthetic mới cho một crawl_request - không phải "có bao
# nhiêu tài khoản" (ở đây không còn pool tài khoản nào, xem docstring của client.py), chỉ là
# trần số lần một TikTokBlockedError đáng để thử lại trước khi chấp nhận lượt chạy này đang
# thất bại vì một lý do mà danh tính mới cũng không sửa được.
#
# Đã nâng hai lần ngày 2026-09-17: lần đầu 2->4, rồi 4->8 khi thử thực tế cho thấy tỉ lệ IP
# sạch thật của pool Mỹ gần 1/4 hoặc 1/5 hơn là ước tính 1/3 ban đầu
# (mỗi lần thử ở đây là một lần rút IP mới thực sự độc lập, không phải lần phí) - theo chỉ đạo rõ ràng
# của chính người dùng, ưu tiên "lượt crawl thực sự có dữ liệu" hơn tốc độ (khoảng cách giữa
# các từ khoá dài hơn thì không sao; một từ khoá âm thầm không ra gì thì không được). 8 lần rút
# độc lập với tỉ lệ sạch thận trọng 20% cho khoảng 83% khả năng có ít nhất một lần thành công
# mỗi crawl_request; mỗi lần rút thất bại tốn khoảng một lần chờ cooldown (khoảng 45-90s), nên
# một lượt chạy xui hoàn toàn có thể mất vài phút - chấp nhận được với những điều trên.
# Giờ là tiktok_hashtag_max_attempts trong proxy_settings của dashboard (mặc định 8).


def _as_cursor(value: Any) -> int | None:
    """Cursor của TikTok lúc là chuỗi ("292"), lúc là số; giá trị lạ coi như không có."""
    try:
        return int(value)
    except TypeError, ValueError:
        return None


class TikTokHashtagSearchSpider(scrapy.Spider):
    """Spider `tiktok_hashtag_search`: cào video theo hashtag qua `/api/challenge/item_list/` bằng danh tính khách
    synthetic mới cho mỗi lần thử (ký ở local, không trình duyệt), gửi lên Kafka `raw_posts`. Khi `bfs_depth` > 0
    còn đi theo các hashtag đi kèm (BFS). Tham số `-a`: `hashtag`, `keyword_id`, `count`, `max_pages`, `dedupe`,
    `bfs_depth`, `movie_context`."""

    name = "tiktok_hashtag_search"

    # Spider này không bao giờ đi qua downloader của Scrapy (nó gọi thẳng curl_cffi để giả dấu
    # vân tay TLS của Chrome thật), nên robots.txt và downloader middleware không áp dụng ở đây.
    custom_settings: ClassVar[dict[str, Any]] = {"ROBOTSTXT_OBEY": False}

    def __init__(
        self,
        hashtag: str = "test",
        keyword_id: str | None = None,
        count: int = 30,
        max_pages: int = 100,
        dedupe: str = "true",
        bfs_depth: int = 0,
        movie_context: str | None = None,
        *args,
        **kwargs,
    ):
        """Khởi tạo `TikTokHashtagSearchSpider`."""
        super().__init__(*args, **kwargs)
        self.hashtag = hashtag
        # Spider này không cần hiểu bên trong - chỉ truyền tiếp lên Kafka ở mỗi bài được publish,
        # giống keyword_id của facebook_search.
        self.keyword_id = keyword_id
        self.count = int(count)
        self.max_pages = int(max_pages)
        self.dedupe_enabled = str(dedupe).lower() not in ("false", "0", "no")
        # 0 với hashtag xếp hàng bằng tay; > 0 chỉ với một bước nhảy BFS đã được người vận hành duyệt
        # (xem crawl_request_consumer.py). Giới hạn ở BFS_MAX_PAGES.
        self.bfs_depth = int(bfs_depth)
        # Thông tin phim (đạo diễn, diễn viên, logline) do cinemark-api gửi kèm - để AI nhận ra hashtag là tên
        # diễn viên/nhân vật của phim khi chọn bước BFS kế tiếp.
        self.movie_context = movie_context
        if self.bfs_depth > 0:
            self.max_pages = min(self.max_pages, BFS_MAX_PAGES)
        self._cache: RedisCache | None = None
        self._post_count = 0
        self._page_new_posts = 0
        self._related_hashtag_counts: Counter[tuple[str, str]] = Counter()
        self._kafka = KafkaPublisher()

    async def start(self):
        """Điểm vào async của Scrapy: thử tới `tiktok_hashtag_max_attempts` lần, mỗi lần một danh tính synthetic mới,
        khi TikTok trả body rỗng; hết proxy thì thoát `PROXY_EXHAUSTED_EXIT_CODE`; bị chặn hết số lần thì thoát mã
        1. Xong thì gửi các hashtag liên quan hàng đầu cho BFS."""
        await self._kafka.start()

        if self.dedupe_enabled:
            self._cache = enable_dedupe_cache(logger)

        # Mọi thứ cần Kafka producer còn chạy đều nằm trong khối try này. Chip hashtag liên quan được
        # ghi gần cuối; dừng producer phải chờ tới sau đó (gọi publish() trên một KafkaPublisher đã
        # dừng sẽ treo).
        try:
            try:
                max_attempts = int(get_setting("tiktok_hashtag_max_attempts"))
                # Đã lấy được dữ liệu ở bất kỳ nguồn nào chưa - quyết định có cần chuyển sang khách không.
                got_data = False
                for attempt in range(1, max_attempts + 1):
                    try:
                        # Thứ tự nguồn danh tính: tài khoản đăng nhập (nhiều dữ liệu nhất) -> tài khoản
                        # làm mới -> khách synthetic. Đo thật 16/12/2026 trên #phimviet: tài khoản lấy
                        # 250-265 video/10 trang, khách chỉ 117-199 và có lần dừng sớm giả. Nên thử tài
                        # khoản trước, nhưng KHÔNG được dừng ở đó - mục tiêu là luôn thu được dữ liệu.
                        async for item in self._crawl_with_best_identity(attempt, got_data):
                            got_data = True
                            yield item
                        if got_data:
                            break
                        # Không rỗng nhưng cũng không có video mới (hashtag hết bài / toàn bài đã thấy):
                        # đổi danh tính không giúp gì, dừng luôn thay vì đốt thêm lượt.
                        logger.info("hashtag_no_new_videos", hashtag=self.hashtag, attempt=attempt)
                        break
                    except TikTokBlockedError as exc:
                        if attempt < max_attempts:
                            logger.warning(
                                "blocked_retrying_with_different_account",
                                attempt=attempt,
                                max_attempts=max_attempts,
                                error=exc,
                            )
                            continue
                        logger.error("blocked", telegram=True, error=exc)
                        sys.exit(1)
                    except pool.ProxyPoolExhaustedError as exc:
                        logger.error("tiktok_proxy_pool_exhausted", telegram=True, error=exc)
                        sys.exit(PROXY_EXHAUSTED_EXIT_CODE)
                    except TikTokNetworkError as exc:
                        # TikTokNetworkError là RuntimeError: phải bắt trước nhánh bên dưới, không thì lỗi proxy bị coi là tài khoản hỏng.
                        if isinstance(exc.__cause__, pool.NoProxyLeaseError):
                            # Lane không có cổng trống: xếp lại job, không báo Telegram.
                            logger.info("tiktok_lane_no_port_requeue", error=exc)
                            sys.exit(PROXY_EXHAUSTED_EXIT_CODE)
                        if isinstance(exc.__cause__, pool.ProxyPoolExhaustedError):
                            logger.error("tiktok_proxy_pool_exhausted", telegram=True, error=exc)
                            sys.exit(PROXY_EXHAUSTED_EXIT_CODE)
                        raise  # lỗi mạng khác: xử lý ở khối except TikTokNetworkError bên ngoài
                    except RuntimeError as exc:
                        logger.error("tiktok_account_unusable", telegram=True, error=exc)
                        sys.exit(1)
            except TikTokRateLimitedError as exc:
                logger.error("rate_limited", telegram=True, error=exc)
                note_transient_error("tiktok", "rate_limited", self._cache)
                sys.exit(1)
            except TikTokNetworkError as exc:
                if isinstance(exc.__cause__, pool.NoProxyLeaseError):
                    logger.info("tiktok_lane_no_port_requeue", error=exc)
                    sys.exit(PROXY_EXHAUSTED_EXIT_CODE)
                if isinstance(exc.__cause__, pool.ProxyPoolExhaustedError):
                    logger.error("tiktok_proxy_pool_exhausted", telegram=True, error=exc)
                    sys.exit(PROXY_EXHAUSTED_EXIT_CODE)
                logger.error(
                    "network_error",
                    telegram=True,
                    error=exc,
                    hint="Kiểm tra kết nối tới dòng platform_proxies của nền tảng 'tiktok' - "
                    "đây là lỗi proxy/mạng, không phải danh tính cũ, bắt lại cookie/device_id/odin_id sẽ không giúp ích.",
                )
                note_transient_error("tiktok", "network_error", self._cache)
                sys.exit(1)

            logger.info("crawl_finished", telegram=True, posts=self._post_count, hashtag=self.hashtag)

            related = top_related_hashtags(self._related_hashtag_counts)
            if related:
                logger.info(
                    "related_hashtags_found",
                    telegram=True,
                    hashtag=self.hashtag,
                    related=[f"#{tag['title']} (id={tag['id']}, seen {tag['count']}x)" for tag in related],
                )
                await self._queue_bfs_hashtags(related)
        finally:
            await self._kafka.stop()

    async def _crawl_with_best_identity(self, attempt: int, got_data: bool) -> AsyncIterator[TikTokVideoItem]:
        """Chọn nguồn danh tính cho lần thử này và crawl bằng nó.

        Thứ tự (đo thật 16/12/2026, #phimviet):
          1. Tài khoản đăng nhập trong pool - nhiều dữ liệu nhất (250-265 video/10 trang).
          2. Tài khoản đó mà KHÔNG ra dữ liệu: coi như danh tính đã cũ, và chuỗi `_crawl_with_fresh_account`
             vốn đã tạo một danh tính mới cho mỗi lần thử, nên lần thử kế tiếp tự nhiên là "làm mới".
          3. Hết lượt thử tài khoản mà vẫn chưa có dữ liệu: chuyển sang danh tính khách synthetic, thứ vẫn
             lấy được 30 video/trang khi tài khoản hỏng (đo 4/4 lần thành công).

        Danh tính khách KHÔNG thay thế tài khoản khi tài khoản còn chạy tốt: nó yếu hơn rõ rệt (117-199 video
        so với 250-265), nên chỉ dùng làm lưới an toàn để một job không trả về rỗng.
        """
        use_account = not got_data and attempt <= ACCOUNT_ATTEMPTS and self._use_logged_in_account()
        # Đã cạn lượt thử tài khoản mà vẫn chưa có dữ liệu: nếu chuyển khách bị tắt thì DỪNG, không được rơi
        # xuống nhánh khách bên dưới (trước đây các attempt sau vẫn rơi vào đó dù cấu hình đã tắt).
        if not got_data and not use_account and attempt > ACCOUNT_ATTEMPTS and not self._guest_fallback_enabled():
            raise TikTokBlockedError(
                f"account produced no data in {ACCOUNT_ATTEMPTS} attempts and the guest fallback is disabled"
            )
        if use_account:
            try:
                async for item in self._crawl_with_account():
                    yield item
                return
            except TikTokBlockedError:
                # Tài khoản trả rỗng: coi là danh tính đã cũ. Để start() thử lại (mỗi lần thử đều tạo danh
                # tính mới), và khi hết lượt thì rơi xuống nhánh khách bên dưới.
                if attempt < ACCOUNT_ATTEMPTS:
                    raise
                if not self._guest_fallback_enabled():
                    raise
                logger.warning(
                    "tiktok_guest_fallback_started",
                    hashtag=self.hashtag,
                    attempt=attempt,
                    reason="account returned no data",
                )
            except pool.ProxyPoolExhaustedError:
                # Nền tảng có tài khoản nhưng hiện không cổng nào dùng được: đó là chuyện của proxy, KHÔNG
                # phải "tài khoản trả rỗng". Vẫn cho khách một cơ hội (khách đi đường proxy khác hẳn), và
                # nếu khách cũng không xin được thì start() nhận đúng lỗi này để requeue.
                logger.warning("tiktok_guest_fallback_started", hashtag=self.hashtag, reason="account has no proxy")
                if not self._guest_fallback_enabled():
                    raise
            except TikTokRateLimitedError, TikTokNetworkError:
                # PHẢI đứng trước nhánh RuntimeError: hai lỗi này là RuntimeError, nhưng không phải "không
                # có tài khoản" - rate limit và lỗi mạng cần start() xử lý (Telegram, requeue), không được
                # lặng lẽ đổi sang danh tính khách.
                raise
            except RuntimeError as exc:
                # Không có dòng tiktok đăng nhập nào trong pool. Không phải lỗi vận hành - đường khách là
                # để luôn thu được dữ liệu, nên đi tiếp thay vì dừng job.
                logger.info("tiktok_guest_fallback_started", hashtag=self.hashtag, reason=f"no account: {exc}"[:120])
                if not self._guest_fallback_enabled():
                    raise

        elif not got_data and attempt == ACCOUNT_ATTEMPTS + 1:
            logger.warning(
                "tiktok_guest_fallback_started",
                hashtag=self.hashtag,
                attempt=attempt,
                reason="account attempts exhausted",
            )

        async for item in self._crawl_with_fresh_account():
            yield item

    def _use_logged_in_account(self) -> bool:
        """Có được thử tài khoản đăng nhập trước không (mặc định có)."""
        try:
            return bool(get_setting_or("tiktok_use_logged_in_account", True))
        except Exception:  # noqa: BLE001 - thiếu cấu hình thì giữ hành vi cũ
            return True

    def _guest_fallback_enabled(self) -> bool:
        """Tài khoản hỏng hết thì có được chuyển sang khách không (mặc định có)."""
        try:
            if not bool(get_setting_or("tiktok_guest_fallback_enabled", True)):
                logger.warning("tiktok_guest_fallback_disabled", hashtag=self.hashtag)
                return False
            return True
        except Exception:  # noqa: BLE001 - thiếu cấu hình thì giữ hành vi cũ
            return True

    async def _crawl_with_account(self) -> AsyncIterator[TikTokVideoItem]:
        """Một lần thử trọn vẹn bằng TÀI KHOẢN ĐĂNG NHẬP trong pool (khác hoàn toàn đường khách: pool +
        proxy ghim của tài khoản, có warm_session vì tài khoản lấy msToken từ jar).

        Không có tài khoản đăng nhập dùng được thì ném `pool.ProxyPoolExhaustedError`/RuntimeError như cũ -
        start() đã có nhánh riêng cho hai lỗi đó, và chúng KHÔNG phải "tài khoản trả rỗng" nên không được
        nuốt ở đây.
        """
        client = await asyncio.to_thread(TikTokHashtagClient, redis_cache=self._cache, require_login=True)
        challenge_id = await asyncio.to_thread(client.resolve_hashtag, self.hashtag)

        if not challenge_id:
            logger.error("hashtag_not_found", telegram=True, hashtag=self.hashtag)
            return

        if self._cache:
            self._cache.sadd(SEEN_HASHTAGS_KEY, str(challenge_id))

        # Tài khoản lấy msToken thật từ jar cookie nên phải warm trước - cùng lý do với đường khách.
        await asyncio.to_thread(client.warm_session)

        async for item in self._crawl(client, challenge_id):
            yield item

    async def _crawl_with_fresh_account(self) -> AsyncIterator[TikTokVideoItem]:
        """Một lần thử trọn vẹn: tạo một danh tính khách synthetic hoàn toàn mới, phân giải
        self.hashtag với nó, rồi crawl mọi trang. Tách khỏi start() để một lần thử lại do
        TikTokBlockedError chạy lại cả quá trình này (danh tính mới, lời gọi resolve_hashtag mới)
        thay vì dùng lại một client gắn với danh tính vừa bị chặn - xem docstring của client.py để
        biết vì sao danh tính mới mới là cách sửa thật ở đây."""
        # to_thread: giờ bản thân __init__ làm I/O mạng chặn (cấp IP mới, tạo cookie khách)
        # và có thể chặn tới khoảng 100s nếu phải chờ hết cooldown xoay IP của nhà cung cấp (xem
        # docstring của clients/proxy_provider.py) - không được chặn event loop mà Kafka
        # producer/các spider khác dùng chung.
        client = await asyncio.to_thread(TikTokHashtagClient, redis_cache=self._cache, synthetic=True)
        challenge_id = await asyncio.to_thread(client.resolve_hashtag, self.hashtag)

        if not challenge_id:
            logger.error("hashtag_not_found", telegram=True, hashtag=self.hashtag)
            return

        if self._cache:
            self._cache.sadd(SEEN_HASHTAGS_KEY, str(challenge_id))

        async for item in self._crawl(client, challenge_id):
            yield item

    async def _queue_bfs_hashtags(self, related: list[dict]) -> None:
        """Lưu các tag liên quan để duyệt trên dashboard. Không bao giờ publish crawl_requests - một cú
        bấm của người vận hành tạo từ khoá và xếp hàng bước nhảy kèm bfs_depth. Ngừng gợi ý tag ở
        BFS_MAX_DEPTH. Khi AI settings đang bật, các tag xuất hiện cùng chung chung bị bỏ."""
        if self.bfs_depth >= BFS_MAX_DEPTH:
            logger.info(
                "bfs_max_depth_reached",
                hashtag=self.hashtag,
                bfs_depth=self.bfs_depth,
            )
            return
        if not self.keyword_id:
            logger.info("related_hashtags_not_stored", hashtag=self.hashtag, reason="no_keyword_id")
            return
        if self._cache is None:
            logger.info("related_hashtags_not_stored", hashtag=self.hashtag, reason="no_cache")
            return
        next_depth = self.bfs_depth + 1
        candidates: list[dict] = []
        for tag in related:
            cid = str(tag.get("id") or "")
            if cid and self._cache.sismember(SEEN_HASHTAGS_KEY, cid):
                continue
            title = str(tag.get("title") or "")
            relevant = await classify_hashtag_relevance(self.hashtag, title, self.movie_context)
            if relevant is False:
                logger.info("bfs_hashtag_rejected_generic", root=self.hashtag, candidate=title)
                continue
            candidates.append({**tag, "bfs_depth": next_depth})
            if len(candidates) >= BFS_MAX_HASHTAGS_PER_RUN:
                break
        if not candidates:
            logger.info("bfs_no_new_hashtags", hashtag=self.hashtag)
            return
        self._cache.set(
            RELATED_HASHTAGS_KEY_TMPL.format(keyword_id=self.keyword_id),
            candidates,
            ttl_seconds=RELATED_HASHTAGS_TTL_SECONDS,
        )
        logger.info(
            "related_hashtags_stored",
            hashtag=self.hashtag,
            keyword_id=self.keyword_id,
            count=len(candidates),
            bfs_depth=next_depth,
        )

    def _has_unseen(self, videos: list[dict[str, Any]]) -> bool:
        """Trang thăm dò chỉ đáng đi tiếp khi có bài chưa thấy - chỉ KIỂM TRA, không đánh dấu (_publish_page mới ghi).

        Returns:
            `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
        """
        if self._cache is None:
            return True
        return any(
            not self._cache.sismember(SEEN_POSTS_KEY, str(video["video_id"]))
            for video in videos
            if video.get("video_id")
        )

    async def _publish_page(self, videos: list[dict]) -> AsyncIterator[TikTokVideoItem]:
        """Khử trùng + publish một trang video đã trích lên RAW_POSTS_TOPIC. Số bài mới của trang
        để lại ở self._page_new_posts (async generator không return được giá trị). Dùng chung với
        tiktok_keyword_search (features/search/search.py)."""
        self._page_new_posts = 0
        for video in videos:
            video_id = video.get("video_id")
            if not video_id:
                continue
            video_id = str(video_id)
            # Giá trị trả về của sadd() vốn đã trả lời "cái này có mới không" trong một lượt nguyên tử -
            # không cần kiểm tra sismember riêng (và không có cuộc đua giữa lần kiểm tra và lần add sau
            # đó).
            if self._cache and self._cache.sadd(SEEN_POSTS_KEY, video_id) == 0:
                continue
            published = await self._kafka.publish(
                topic=RAW_POSTS_TOPIC,
                key=f"tiktok:{video_id}",
                value={"platform": "tiktok", "keyword_id": self.keyword_id, **video},
            )
            if not published:
                if self._cache:
                    # Chưa tới Kafka: bỏ khỏi set "đã thấy" để lượt crawl sau thử lại thay vì bỏ
                    # qua video này mãi mãi.
                    self._cache.srem(SEEN_POSTS_KEY, video_id)
                continue
            self._page_new_posts += 1
            self._post_count += 1
            log_crawled_post(
                logger,
                platform="tiktok",
                post_id=video_id,
                text=video.get("desc"),
                author=video.get("author_username"),
                url=video.get("url"),
                likes=video.get("like_count"),
                comments=video.get("comment_count"),
                shares=video.get("share_count"),
                views=video.get("play_count"),
            )
            yield TikTokVideoItem(hashtag=self.hashtag, **video)

    async def _crawl(self, client: TikTokHashtagClient, challenge_id: str) -> AsyncIterator[TikTokVideoItem]:
        async def fetch(at: int, *, count_block: bool = True) -> dict[str, Any]:
            return await asyncio.to_thread(
                client.search_hashtag, challenge_id, at, self.count, self.hashtag, count_block=count_block
            )

        cursor = 0
        page = 1
        empty_new_streak = 0
        # Ngân sách thăm dò quá chỗ TikTok báo hết, cho cả lượt chạy (xem probe.py).
        budget = ProbeBudget(int(get_setting("tiktok_probe_requests")))
        response = await fetch(cursor)

        while True:
            videos = extract_response(response)
            update_related_hashtag_counts(response, self._related_hashtag_counts, exclude_ids={challenge_id})

            async for item in self._publish_page(videos):
                yield item
            new_posts = self._page_new_posts

            if new_posts == 0:
                empty_new_streak += 1
            else:
                empty_new_streak = 0

            logger.info(
                "page_crawled",
                page=page,
                new_posts=new_posts,
                fetched=len(videos),
                empty_new_streak=empty_new_streak,
            )

            if empty_new_streak >= MAX_CONSECUTIVE_EMPTY_NEW_PAGES:
                logger.info(
                    "keyword_skipped_no_new_posts",
                    hashtag=self.hashtag,
                    keyword_id=self.keyword_id,
                    pages=page,
                    empty_new_streak=empty_new_streak,
                    hint=f"{MAX_CONSECUTIVE_EMPTY_NEW_PAGES} consecutive pages with 0 new posts - stopping this keyword",
                )
                break

            if page >= self.max_pages:
                break

            next_cursor = _as_cursor(response.get("cursor"))
            if response.get("hasMore") and next_cursor is not None and next_cursor != cursor:
                cursor = next_cursor
                response = await fetch(cursor)
                page += 1
                continue

            # TikTok báo hết (hasMore=false, hoặc cursor đứng yên): thử vài cursor lớn hơn trước khi bỏ hashtag - "hết"
            # của nó chỉ là hết của một cursor (probe.py). Hết ngân sách / không còn video thì mới dừng thật.
            if page < PROBE_MIN_PAGES:
                break

            # Mốc nhảy là cursor ĐÃ GỬI, không phải cursor TikTok trả về: ở chỗ hết, cursor trả về thường nhảy vọt
            # (gửi 90 -> trả 110) và vùng bị nhảy qua vẫn còn video (đo 17/11: từ 90 ra thêm 11 video ở 91/99/100,
            # còn đi từ 110 chỉ ra 1).
            probed = await probe_past_end(
                lambda at: fetch(at, count_block=False),
                cursor,
                budget,
                hashtag=self.hashtag,
                has_new=self._has_unseen,
            )
            if probed is None:
                break
            cursor, response = probed
            page += 1
