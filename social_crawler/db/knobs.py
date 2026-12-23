"""Bảng khai báo các núm chỉnh việc cào đọc từ `proxy_settings` (dashboard Settings › Proxy) và MỘT hàm đọc `knob(key)`.

Trước đây mỗi núm có một hàm `cfg_*()` một dòng riêng ở từng job, và một số núm nằm ở biến môi trường (.env). Giờ mỗi núm chỉ là một
dòng trong `KNOBS`: kiểu, mặc định, min/max. `knob(key)` đọc giá trị (cache của `proxy_settings`, sửa trên dashboard có hiệu lực
trong vòng một phút), ép kiểu và kẹp vào [min, max].

Hai loại núm:
  - `in_api=True`: cinemark-api đã khai báo khoá này (nguồn sự thật, xem ProxySettings). Thiếu khoá = cinemark-api chạy bản cũ -> raise
    SettingsUnavailable như `get_setting`. `default` ở đây chỉ để đối chiếu.
  - `in_api=False`: núm mới chuyển từ biến môi trường sang. cinemark-api chưa khai báo thì dùng `default` (= mặc định cũ của code), nên
    deploy spider-hub trước cinemark-api vẫn chạy y như trước. Khi thêm khoá vào ProxySettings của cinemark-api: dùng đúng default,
    min, max ở bảng này rồi đổi `in_api=True`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from social_crawler.db.proxy_settings import get_setting, get_setting_or


@dataclass(frozen=True)
class Knob:
    """Khai báo một núm: `kind` là int / float / str / list_str / list_int / list_float / int_set."""

    kind: str
    default: Any
    minimum: float | None = None
    maximum: float | None = None
    in_api: bool = True


def _api(kind: str, default: Any, minimum: float | None = None, maximum: float | None = None) -> Knob:
    return Knob(kind, default, minimum, maximum, in_api=True)


def _new(kind: str, default: Any, minimum: float | None = None, maximum: float | None = None) -> Knob:
    return Knob(kind, default, minimum, maximum, in_api=False)


KNOBS: dict[str, Knob] = {
    # Hạn mức request tài khoản Facebook / Threads (runtime/search_budget.py)
    "fb_daily_request_cap": _api("int", 400, 0, 100000),
    "fb_cap_rest_until": _api("str", "05:30"),
    "fb_budget_periods": _api("list_str", "05:30,12:00,18:00"),
    "fb_fresh_share": _api("float", 0.4, 0, 1),
    "fb_hourly_request_cap": _api("int", 0, 0, 100000),
    "threads_hourly_request_cap": _api("int", 0, 0, 100000),
    "fb_fresh_periods": _api("list_str", "06:00,09:00,12:00,15:00,18:00,21:00"),
    "fb_deep_periods": _api(
        "list_str",
        "06:00,07:00,08:00,09:00,10:00,11:00,12:00,13:00,14:00,15:00,16:00,17:00,18:00,19:00,20:00,21:00,22:00",
    ),
    "fb_new_account_ramp": _api("list_float", "0.2,0.4,0.7"),
    "fb_new_account_daily_cap": _api("int", 500, 0, 100000),
    "fb_restart_daily_caps": _api("list_int", "100,150,200,300"),
    "fb_restart_idle_days": _api("int", 3, 0, 365),
    # Giới hạn làm việc liên tục có đăng nhập (runtime/facebook_run_budget.py)
    "fb_run_max_requests": _api("int", 100, 0, 100000),
    "fb_run_max_seconds": _api("int", 1800, 0, 86400),
    "fb_run_rest_seconds": _api("int", 900, 0, 86400),
    # Cập nhật số liệu bài Facebook không đăng nhập (consumer/jobs/post_metrics.py)
    "fb_logged_out_delay_seconds": _api("float", 4.0, 0, 120),
    "fb_logged_out_jitter_seconds": _api("float", 2.0, 0, 60),
    "fb_logged_out_block_strikes": _api("int", 3, 1, 20),
    "fb_logged_out_cooldown_minutes": _api("int", 60, 1, 1440),
    "fb_logged_out_proxy_ids": _api("int_set", ""),
    # Đọc page Facebook không đăng nhập (consumer/jobs/public_page.py)
    "fb_public_pages_block_strikes": _api("int", 3, 1, 20),
    "fb_public_pages_cooldown_minutes": _api("int", 120, 1, 1440),
    "fb_public_pages_max_pages": _api("int", 0, 0, 1000),
    "fb_public_pages_since_days": _api("int", 60, 1, 3650),
    "fb_public_pages_ip_check_seconds": _api("int", 60, 5, 3600),
    "fb_public_pages_request_interval": _api("float", 3.0, 0, 120),
    "fb_public_pages_max_pace": _api("int", 8, 1, 64),
    "fb_public_pages_min_rest_seconds": _api("int", 300, 0, 86400),
    # Kênh Threads không đăng nhập (consumer/jobs/threads_channel.py)
    "threads_channel_since_days": _api("int", 30, 1, 3650),
    "threads_channel_max_pages": _api("int", 20, 1, 500),
    "threads_channel_request_interval": _api("float", 3.0, 0, 120),
    "threads_channel_cooldown_minutes": _api("int", 30, 1, 1440),
    "threads_channel_rotating_retries": _api("int", 3, 0, 20),
    # YouTube (consumer/jobs/youtube.py, consumer/queues.py)
    "youtube_proxy_rest_seconds": _api("int", 600, 10, 86400),
    # --- Núm chuyển từ biến môi trường (cinemark-api đã khai báo, 23/12/2026) ---
    # Facebook có đăng nhập: giãn cách request (spiders/facebook/auth/graphql_client.py)
    "facebook_request_interval_seconds": _new("float", 5.0, 0, 600),
    "facebook_request_jitter_seconds": _new("float", 5.0, 0, 600),
    "facebook_long_pause_chance": _new("float", 0.05, 0, 1),
    "facebook_long_pause_min_seconds": _new("float", 15.0, 0, 3600),
    "facebook_long_pause_max_seconds": _new("float", 40.0, 0, 3600),
    # Facebook: độ sâu / số làn
    "facebook_no_new_pages": _new("int", 10, 1, 1000),
    "facebook_lanes": _new("int", 2, 1, 32),
    "facebook_videos_pages": _new("int", 0, 0, 100),
    "facebook_daily_sweep_days": _new("int", 0, 0, 365),
    "facebook_deep_window_days": _new("int", 7, 1, 365),
    "facebook_deep_windows_per_job": _new("int", 2, 1, 50),
    "facebook_deep_floor_days": _new("int", 365, 1, 3650),
    "facebook_deep_empty_windows_done": _new("int", 4, 1, 100),
    "page_feed_overlap_hours": _new("float", 6.0, 0, 168),
    # Threads có đăng nhập: giãn cách request + độ sâu (spiders/threads/auth/graphql_client.py, features/search)
    "threads_request_interval_seconds": _new("float", 2.5, 0, 600),
    "threads_request_jitter_seconds": _new("float", 2.5, 0, 600),
    "threads_long_pause_chance": _new("float", 0.05, 0, 1),
    "threads_long_pause_min_seconds": _new("float", 10.0, 0, 3600),
    "threads_long_pause_max_seconds": _new("float", 30.0, 0, 3600),
    "threads_max_pages": _new("int", 130, 1, 1000),
    "threads_empty_new_pages": _new("int", 25, 1, 1000),
    "threads_seen_only_pages": _new("int", 80, 1, 1000),
    # YouTube
    "youtube_search_modes": _new(
        "list_str", "relevance,today,week,month,year,shorts,videos,under4,4to20,over20,view_count,newest"
    ),
    "youtube_seen_only_pages": _new("int", 5, 1, 100),
    "youtube_max_consecutive_junk": _new("int", 10, 0, 1000),
    "youtube_meta_concurrency": _new("int", 6, 1, 50),
    "youtube_comments_max": _new("int", 1000, 1, 100000),
    "youtube_channel_max_videos": _new("int", 200, 1, 10000),
    "youtube_block_rest_seconds": _new("float", 60.0, 1, 3600),
    "youtube_seen_posts_ttl_seconds": _new("int", 86400, 60, 2592000),
    "youtube_transcript_exit_rest_seconds": _new("int", 1800, 60, 86400),
    "youtube_transcript_concurrency": _new("int", 2, 1, 20),
}


def _split(raw: Any) -> list[str]:
    return [item.strip() for item in str(raw).split(",") if item.strip()]


def _clamp(value: float, knob: Knob) -> float:
    if knob.minimum is not None and value < knob.minimum:
        return knob.minimum
    if knob.maximum is not None and value > knob.maximum:
        return knob.maximum
    return value


def _convert(raw: Any, knob: Knob) -> Any:
    kind = knob.kind
    if kind == "int":
        return int(_clamp(int(float(raw)), knob))
    if kind == "float":
        return float(_clamp(float(raw), knob))
    if kind == "str":
        return str(raw)
    if kind == "list_str":
        return _split(raw)
    if kind == "list_int":
        return [int(item) for item in _split(raw)]
    if kind == "list_float":
        return [float(item) for item in _split(raw)]
    if kind == "int_set":
        return {int(item) for item in _split(raw)}
    raise ValueError(f"unknown knob kind: {kind}")


def knob(key: str) -> Any:
    """Giá trị hiện tại của một núm (đúng kiểu, đã kẹp min/max). Khoá chưa khai báo trong `KNOBS` là lỗi lập trình.

    Args:
        key: Tên khoá trong proxy_settings.

    Returns:
        int / float / str / list / set tuỳ `Knob.kind`.
    """
    spec = KNOBS[key]
    raw = get_setting(key) if spec.in_api else get_setting_or(key, spec.default)
    return _convert(raw, spec)
