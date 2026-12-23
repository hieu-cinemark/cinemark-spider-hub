"""Bể lối ra (proxy / IP máy) dùng chung cho các job không đăng nhập: chọn lối ra còn dùng được, đếm lần bị chặn liên tiếp
và cho lối ra nghỉ (cooldown) khi bị chặn đủ ngưỡng.

Trước đây năm chỗ tự viết lại phần này (đọc page Facebook, cập nhật số bài, kênh Threads, YouTube, bình luận công khai).
Điểm khác nhau giữa các chỗ được đưa vào tham số của `ExitPool`:

  - tên khoá Redis (cooldown_key / strikes_key) do chỗ gọi đặt, để khoá đang tồn tại trên VPS vẫn đọc được sau khi deploy;
  - persist=False: cooldown/strikes chỉ nằm trong bộ nhớ tiến trình (YouTube), không đụng Redis;
  - ip_release: lối ra nghỉ nhưng IP đã đổi sang IP chưa từng bị chặn thì được dùng lại ngay (proxy IP động của page Facebook).

Khoá Redis ghép từ mẫu có chỗ `{key}` = `Exit.key` (id proxy, tên lối ra hoặc URL tuỳ chỗ gọi).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from curl_cffi import requests as cffi_requests

from social_crawler.runtime.pool import build_proxy_url


@dataclass(frozen=True)
class Exit:
    """Một lối ra: `key` ghép vào khoá Redis, `url` là proxy (None = đi thẳng IP máy), `proxy` là dòng DB nếu có."""

    key: str
    url: str | None = None
    proxy: dict[str, Any] | None = None
    rotating: bool = False


def proxy_exit(row: dict[str, Any], *, prefix: str = "") -> Exit:
    """Tạo `Exit` từ một dòng proxy; `prefix` đặt trước id khi khoá cũ có dạng `proxy12`.

    Args:
        row: Dòng proxy.
        prefix: Tiền tố của khoá (mặc định rỗng).

    Returns:
        Lối ra tương ứng với dòng proxy.
    """
    url = build_proxy_url(row) if row.get("url") else None
    return Exit(key=f"{prefix}{row['id']}", url=url, proxy=row, rotating=row.get("ip_type") == "rotating")


@dataclass(frozen=True)
class IpRelease:
    """Ba khoá Redis và ngưỡng đo của cơ chế "đổi IP thì thôi nghỉ". IP từng bị chặn được nhớ riêng vì cổng xoay có thể
    quay lại IP cũ."""

    check_key: str
    exit_blocked_ip_key: str
    blocked_ip_key: str
    check_seconds: Callable[[], int]
    # Mã sự kiện log khi nhận ra IP đã đổi (chỗ gọi đặt để giữ mã cũ).
    changed_log_event: str


def _exit_ip(proxy: dict[str, Any]) -> str | None:
    """IP ra ngoài của proxy (api.ipify.org); None khi không đo được."""
    try:
        url = build_proxy_url(proxy)
        response = cffi_requests.get("https://api.ipify.org", proxies={"http": url, "https": url}, timeout=10)
    except Exception:  # noqa: BLE001 - không đo được thì giữ nguyên cooldown
        return None
    ip = (response.text or "").strip()
    return ip if response.status_code == 200 and ip.replace(".", "").isdigit() and ip.count(".") == 3 else None


class _MemoryStore:
    """Kho khoá-giá trị trong bộ nhớ, có TTL, cùng giao diện get/set/delete với RedisCache (cho persist=False)."""

    def __init__(self) -> None:
        """Khởi tạo kho rỗng."""
        self._data: dict[str, tuple[Any, float | None]] = {}

    def get(self, key: str) -> Any:
        """Đọc giá trị còn hạn, None nếu không có hoặc đã hết hạn."""
        item = self._data.get(key)
        if item is None:
            return None
        value, expires = item
        if expires is not None and expires <= time.monotonic():
            del self._data[key]
            return None
        return value

    def set(self, key: str, value: Any, ttl_seconds: int | None = None) -> None:
        """Ghi giá trị, hết hạn sau ttl_seconds giây (None = không hết hạn)."""
        self._data[key] = (value, time.monotonic() + ttl_seconds if ttl_seconds else None)

    def delete(self, key: str) -> None:
        """Xoá khoá nếu có."""
        self._data.pop(key, None)

    def clear(self) -> None:
        """Xoá toàn bộ."""
        self._data.clear()


class ExitPool:
    """Chọn lối ra, đếm lần bị chặn và cho nghỉ. Cùng một pool có thể dùng từ nhiều luồng (thao tác Redis độc lập từng khoá)."""

    def __init__(
        self,
        name: str,
        list_fn: Callable[[], list[Exit]],
        *,
        strikes: Callable[[], int],
        cooldown_seconds: Callable[[], int],
        cooldown_key: str,
        strikes_key: str | None = None,
        persist: bool = True,
        ip_release: IpRelease | None = None,
        log: Any = None,
    ) -> None:
        """Khởi tạo `ExitPool`.

        Args:
            name: Tên pool (dùng cho log).
            list_fn: Hàm trả danh sách lối ra hiện có.
            strikes: Số lần bị chặn liên tiếp thì cho nghỉ.
            cooldown_seconds: Thời gian nghỉ, giây.
            cooldown_key: Mẫu khoá cooldown, có chỗ `{key}`.
            strikes_key: Mẫu khoá đếm lần chặn, có chỗ `{key}` (None = không đếm, chặn là nghỉ ngay).
            persist: True = lưu ở Redis (truyền cache vào từng hàm); False = chỉ trong bộ nhớ tiến trình.
            ip_release: Cấu hình "đổi IP thì thôi nghỉ" (cần persist=True).
            log: Logger để ghi sự kiện đổi IP.
        """
        self.name = name
        self._list_fn = list_fn
        self._strikes = strikes
        self._cooldown_seconds = cooldown_seconds
        self._cooldown_key = cooldown_key
        self._strikes_key = strikes_key
        self._persist = persist
        self._ip = ip_release
        self._log = log
        self._memory = _MemoryStore()

    def _store(self, cache: Any) -> Any:
        return cache if self._persist else self._memory

    def exits(self) -> list[Exit]:
        """Danh sách lối ra hiện có (gọi `list_fn`)."""
        return self._list_fn()

    def reset(self) -> None:
        """Xoá trạng thái trong bộ nhớ (dùng cho test; chỉ có tác dụng với persist=False)."""
        self._memory.clear()

    def in_cooldown(self, cache: Any, exit_: Exit) -> bool:
        """Lối ra có đang nghỉ không."""
        return bool(self._store(cache).get(self._cooldown_key.format(key=exit_.key)))

    def available(self, cache: Any, exits: list[Exit] | None = None) -> list[Exit]:
        """Các lối ra không đang nghỉ (không áp dụng cơ chế đổi IP)."""
        candidates = self.exits() if exits is None else exits
        return [e for e in candidates if not self.in_cooldown(cache, e)]

    def pick(
        self,
        cache: Any,
        *,
        exits: list[Exit] | None = None,
        accept: Callable[[Exit], bool] | None = None,
        start: int = 0,
    ) -> Exit | None:
        """Chọn một lối ra dùng được: bỏ lối ra không qua `accept`, lối ra đang nghỉ (trừ khi IP đã đổi).

        Args:
            cache: Bộ nhớ đệm Redis (bỏ qua khi persist=False).
            exits: Danh sách đã đọc sẵn (mặc định gọi `list_fn`).
            accept: Điều kiện thêm của chỗ gọi (ví dụ đang đủ số job song song).
            start: Vị trí bắt đầu duyệt; chỗ gọi tự tăng giữa các lần để xoay vòng (0 = luôn lấy lối ra đầu tiên dùng được).

        Returns:
            Lối ra được chọn, hoặc `None` khi không còn lối ra nào.
        """
        candidates = self.exits() if exits is None else exits
        if not candidates:
            return None
        for offset in range(len(candidates)):
            exit_ = candidates[(start + offset) % len(candidates)]
            if accept is not None and not accept(exit_):
                continue
            if not self.in_cooldown(cache, exit_) or self._released_by_new_ip(cache, exit_):
                return exit_
        return None

    def report(
        self,
        cache: Any,
        exit_: Exit,
        *,
        blocked: bool,
        status: Any = 1,
        immediate: bool = False,
        ip_check_ttl: int | None = None,
    ) -> bool:
        """Ghi kết quả một lần dùng lối ra: sạch thì xoá bộ đếm; bị chặn đủ ngưỡng (hoặc `immediate`) thì cho nghỉ.

        Args:
            cache: Bộ nhớ đệm Redis (bỏ qua khi persist=False).
            exit_: Lối ra vừa dùng.
            blocked: Lần dùng này có bị chặn không.
            status: Giá trị ghi vào khoá cooldown (thường là trạng thái chặn).
            immediate: True = kết luận ngay không cần đủ ngưỡng (server báo hạn chế rõ ràng).
            ip_check_ttl: Thời gian tối thiểu trước khi đo lại IP (xem `cooldown`).

        Returns:
            True khi lối ra vừa bị cho nghỉ.
        """
        store = self._store(cache)
        strikes_key = self._strikes_key.format(key=exit_.key) if self._strikes_key else None
        if not blocked:
            if strikes_key:
                store.delete(strikes_key)
            return False
        if strikes_key:
            strikes = int(store.get(strikes_key) or 0) + 1
            if not immediate and strikes < self._strikes():
                store.set(strikes_key, strikes, ttl_seconds=self._cooldown_seconds())
                return False
            store.delete(strikes_key)
        self.cooldown(cache, exit_, status, ip_check_ttl=ip_check_ttl)
        return True

    def cooldown(
        self,
        cache: Any,
        exit_: Exit,
        value: Any = 1,
        *,
        ttl_seconds: int | None = None,
        ip_check_ttl: int | None = None,
    ) -> None:
        """Cho lối ra nghỉ. Có `ip_release` thì đặt mốc đo IP và nhớ IP vừa bị chặn.

        Args:
            cache: Bộ nhớ đệm Redis (bỏ qua khi persist=False).
            exit_: Lối ra cần nghỉ.
            value: Giá trị ghi vào khoá cooldown.
            ttl_seconds: Thời gian nghỉ (mặc định `cooldown_seconds`).
            ip_check_ttl: Khoảng nghỉ tối thiểu trước lần đo IP đầu tiên (mặc định `ip_release.check_seconds`).
        """
        store = self._store(cache)
        ttl = ttl_seconds if ttl_seconds is not None else self._cooldown_seconds()
        store.set(self._cooldown_key.format(key=exit_.key), value, ttl_seconds=ttl)
        if self._ip is None or exit_.proxy is None:
            return
        store.set(
            self._ip.check_key.format(key=exit_.key),
            1,
            ttl_seconds=ip_check_ttl if ip_check_ttl is not None else self._ip.check_seconds(),
        )
        # Đo trước khi job kế tiếp được gửi: IP này là IP vừa bị chặn. Cổng vừa xoay thì lần sau đo ra IP mới và chạy tiếp ngay.
        blocked_ip = _exit_ip(exit_.proxy)
        if blocked_ip:
            self._remember_blocked_ip(store, exit_.key, blocked_ip)

    def _remember_blocked_ip(self, store: Any, key: str, ip: str) -> None:
        ttl = self._cooldown_seconds()
        store.set(self._ip.exit_blocked_ip_key.format(key=key), ip, ttl_seconds=ttl)
        store.set(self._ip.blocked_ip_key.format(ip=ip), 1, ttl_seconds=ttl)

    def _released_by_new_ip(self, cache: Any, exit_: Exit) -> bool:
        """Tối đa một lần đo mỗi `check_seconds` cho mỗi lối ra. Lúc chặn không đo được IP thì lần đo này làm mốc."""
        if self._ip is None or exit_.proxy is None:
            return False
        if not cache.set_nx(self._ip.check_key.format(key=exit_.key), 1, ttl_seconds=self._ip.check_seconds()):
            return False
        ip = _exit_ip(exit_.proxy)
        if not ip:
            return False
        blocked_ip = cache.get(self._ip.exit_blocked_ip_key.format(key=exit_.key))
        if blocked_ip is None:
            self._remember_blocked_ip(cache, exit_.key, ip)
            return False
        if ip == blocked_ip or cache.get(self._ip.blocked_ip_key.format(ip=ip)):
            return False
        cache.delete(self._cooldown_key.format(key=exit_.key))
        if self._strikes_key:
            cache.delete(self._strikes_key.format(key=exit_.key))
        cache.delete(self._ip.exit_blocked_ip_key.format(key=exit_.key))
        if self._log is not None:
            self._log.info(self._ip.changed_log_event, proxy_id=exit_.key, blocked_ip=blocked_ip, new_ip=ip)
        return True
