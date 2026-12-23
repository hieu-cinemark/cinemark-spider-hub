"""Lỗi đổi cấu trúc thay cho app.exceptions của data-miner (nơi chép logic YouTube sang, 13/11/2026). Log dùng
core.logger.get_logger như các module khác; proxy do chỗ gọi truyền vào từng hàm (proxy=...)."""

from __future__ import annotations


class CrawlerBaseError(Exception):
    pass


class YouTubeStructureChangedError(CrawlerBaseError):
    """YouTube đổi cấu trúc phản hồi - kèm đường dẫn khoá để sửa parser."""

    def __init__(self, message: str, context: dict | None = None):
        """Khởi tạo `YouTubeStructureChangedError`."""
        super().__init__(message)
        self.context = context or {}

    def __str__(self) -> str:
        base = super().__str__()
        return f"{base} | context={self.context}" if self.context else base
