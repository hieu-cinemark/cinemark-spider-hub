"""Các hằng số nền tảng dùng chung trong toàn `social_crawler`."""

from __future__ import annotations

ALL_PLATFORMS: tuple[str, ...] = ("facebook", "threads", "tiktok")
META_PLATFORMS: frozenset[str] = frozenset({"facebook", "threads"})
