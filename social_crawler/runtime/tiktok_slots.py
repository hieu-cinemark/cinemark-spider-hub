"""Giới hạn số job TikTok chạy cùng lúc trong một tiến trình consumer, đổi được từ dashboard không cần restart.

Vòng Kafka của TikTok chỉ chuyển message sang hàng đợi Redis (consumer/dispatch.py, khoá TIKTOK_QUEUE_KEY); lúc khởi động luôn tạo
TIKTOK_MAX_LANES worker (consumer/queues.run_tiktok_lane) lấy job từ hàng đợi đó, nên số job song song không phụ thuộc số partition
của crawl_requests (trước 12/12/2026 mỗi lane là một consumer Kafka và job cùng key dồn vào một partition). Mỗi worker xin chỗ ở
bộ giới hạn này TRƯỚC khi lấy job. Số job được chạy THẬT SỰ song song do bộ giới hạn quyết định, đọc từ proxy_settings:

  - `tiktok_lanes` > 0: đúng số đó; 0 = phần chia của `lanes_total` (runtime/lane_budget.py).
  - Luôn nằm trong [1, TIKTOK_MAX_LANES] và không vượt số cổng lease của nguồn tiktok_synthetic_provider (mỗi job một cổng riêng).
  - Đọc lại từ cài đặt tối đa mỗi REFRESH_SECONDS giây; hạ giới hạn không ngắt job đang chạy, chỉ chặn job mới bắt đầu.

Worker vượt giới hạn không lấy job (job nằm yên trong hàng đợi Redis) và chờ tới khi có chỗ."""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Callable

from social_crawler.core.logger import get_logger
from social_crawler.runtime import lane_budget

logger = get_logger(__name__)

# TIKTOK_LANES là tên cũ của biến này: còn đặt thì vẫn được tính là số lane tối đa.
DEFAULT_MAX_LANES = 4
REFRESH_SECONDS = 30.0


def max_lanes_from_env() -> int:
    """Số worker TikTok tạo lúc khởi động: TIKTOK_MAX_LANES, không có thì TIKTOK_LANES (tên cũ), không có thì 4."""
    raw = os.getenv("TIKTOK_MAX_LANES") or os.getenv("TIKTOK_LANES") or str(DEFAULT_MAX_LANES)
    return max(1, int(raw))


def resolve_limit(explicit: int, total: int, max_lanes: int) -> int:
    """Số job TikTok được chạy cùng lúc: `explicit` > 0 dùng số đó, 0 thì lấy phần chia của `total`; chặn trong [1, max_lanes]."""
    return max(1, min(int(max_lanes), lane_budget.resolve(explicit, total)))


def clamp_to_ports(limit: int, ports: int | None) -> int:
    """Giới hạn không vượt số cổng lease (tối thiểu 1); `ports` None = nguồn chưa cấu hình, không giới hạn theo cổng."""
    if ports is None:
        return limit
    return max(1, min(limit, ports))


def read_lane_settings() -> tuple[int, int, int | None]:
    """(tiktok_lanes, lanes_total, số cổng lease) từ proxy_settings (đồng bộ, có cache 60s ở db/proxy_settings) và nguồn proxy.
    cinemark-api bản cũ chưa có khoá tiktok_lanes thì coi là 0 (tự chia). Không đếm được cổng thì không giới hạn theo cổng."""
    from social_crawler.clients import proxy_provider
    from social_crawler.db.proxy_settings import get_proxy_settings

    settings = get_proxy_settings()
    explicit = int(settings.get("tiktok_lanes", 0))
    total = int(settings["lanes_total"])
    # Đếm cổng lỗi (D1 lỗi) hoặc ra 0 cổng: raise để bộ giới hạn giữ giới hạn trước đó, không tụt về 1. None = nguồn chưa cấu hình.
    ports = proxy_provider.lane_port_count(str(settings["tiktok_synthetic_provider"]))
    if ports == 0:
        raise RuntimeError("tiktok_synthetic_provider has no lease ports (or the port list could not be read)")
    return explicit, total, ports


class TikTokSlotLimiter:
    """Bộ giới hạn dùng chung cho mọi worker TikTok trong tiến trình (một vòng asyncio)."""

    def __init__(
        self,
        max_lanes: int,
        read_settings: Callable[[], tuple[int, int, int | None]] = read_lane_settings,
        refresh_seconds: float = REFRESH_SECONDS,
    ) -> None:
        """Khởi tạo `TikTokSlotLimiter`."""
        self.max_lanes = max(1, int(max_lanes))
        self.running = 0
        self._read_settings = read_settings
        self._refresh_seconds = refresh_seconds
        self._limit = 1
        self._checked_at: float | None = None
        self._refresh_lock = asyncio.Lock()

    async def current_limit(self) -> int:
        """Giới hạn hiện hành; đọc lại cài đặt nếu đã quá refresh_seconds. Đọc lỗi thì giữ giới hạn trước đó (lần đầu: 1)."""
        now = time.monotonic()
        if self._checked_at is not None and now - self._checked_at < self._refresh_seconds:
            return self._limit
        async with self._refresh_lock:
            now = time.monotonic()
            if self._checked_at is not None and now - self._checked_at < self._refresh_seconds:
                return self._limit
            try:
                explicit, total, ports = await asyncio.to_thread(self._read_settings)
                new_limit = clamp_to_ports(resolve_limit(explicit, total, self.max_lanes), ports)
            except Exception as exc:  # noqa: BLE001 - cài đặt lỗi không được làm chết lane, giữ giới hạn cũ
                logger.warning("tiktok_limit_read_failed", error=exc, keeping=self._limit)
                new_limit = self._limit
            first_read = self._checked_at is None
            self._checked_at = time.monotonic()
            if new_limit != self._limit:
                if not first_read:
                    logger.info("tiktok_limit_changed", old=self._limit, new=new_limit, max_lanes=self.max_lanes)
                self._limit = new_limit
            return self._limit

    def try_acquire(self) -> bool:
        """Chiếm một chỗ ngay nếu còn (đồng bộ, không await giữa lúc kiểm tra và lúc tăng nên không lane nào chen vào được), dùng giới
        hạn đã lưu - gọi `await current_limit()` trước đó để giới hạn được làm mới."""
        if self.running < self._limit:
            self.running += 1
            return True
        return False

    def release(self) -> None:
        """Trả lại một chỗ."""
        self.running = max(0, self.running - 1)


_limiter: TikTokSlotLimiter | None = None


def get_limiter() -> TikTokSlotLimiter:
    """Bộ giới hạn chung của tiến trình (tạo ở lần gọi đầu, trong vòng asyncio đang chạy)."""
    global _limiter
    if _limiter is None:
        _limiter = TikTokSlotLimiter(max_lanes_from_env())
    return _limiter


async def try_hold_slot() -> bool:
    """Làm mới giới hạn rồi chiếm một chỗ TikTok nếu còn. True = đã giữ chỗ: chỗ gọi PHẢI nhả bằng drop_slot() (không chạy job)
    hoặc held_job() (chạy job), kể cả khi lỗi hoặc bị huỷ."""
    limiter = get_limiter()
    await limiter.current_limit()
    return limiter.try_acquire()


def drop_slot() -> None:
    """Nhả chỗ đã giữ bằng try_hold_slot() mà cuối cùng không chạy job nào (không có gì để nhả cổng)."""
    get_limiter().release()


async def finish_job(release_ports: bool) -> None:
    """Kết thúc một job chạy dưới chỗ đã giữ bằng try_hold_slot(): nhả cổng proxy của lane (khi release_ports) rồi nhả chỗ, kể cả khi
    nhả cổng lỗi hoặc bị huỷ. Job bị bỏ qua trước khi bắt đầu chưa lease cổng nào thì truyền release_ports=False."""
    try:
        if release_ports:
            await asyncio.shield(asyncio.to_thread(release_lane_ports))
    finally:
        get_limiter().release()


def lane_holds_ports() -> bool:
    """Lane hiện tại có đang giữ cổng proxy không (clients/proxy_provider.lane_holds_ports); lỗi thì coi là có, để vẫn nhả."""
    from social_crawler.clients import proxy_provider

    try:
        return proxy_provider.lane_holds_ports()
    except Exception as exc:  # noqa: BLE001 - không chắc thì cứ nhả
        logger.warning("tiktok_lane_ports_check_failed", error=exc)
        return True


def release_lane_ports() -> None:
    """Nhả cổng proxy mà lane hiện tại giữ (clients/proxy_provider.release_lane_ports); lỗi chỉ log, TTL sẽ tự hết hạn."""
    from social_crawler.clients import proxy_provider

    try:
        proxy_provider.release_lane_ports()
    except Exception as exc:  # noqa: BLE001 - nhả cổng là best-effort
        logger.warning("tiktok_lane_ports_release_failed", error=exc)
