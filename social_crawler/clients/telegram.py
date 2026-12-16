from __future__ import annotations

import httpx
import structlog

from social_crawler.settings import TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID

# Dùng cấu hình structlog của tiến trình và đánh dấu nguồn để tránh gửi lại lỗi Telegram.
logger = structlog.get_logger(_module=__name__)

TELEGRAM_API_URL = "https://api.telegram.org/bot{token}/sendMessage"


def telegram_enabled() -> bool:
    """Kiểm tra đã cấu hình cả bot và kênh nhận cảnh báo."""
    return bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)


def send_telegram_message(text: str) -> None:
    """Gửi cảnh báo ngắn và ghi lỗi để tác vụ cào có thể tiếp tục.

    Args:
        text: Nội dung cảnh báo. Telegram nhận tối đa 4096 ký tự đầu.
    """
    if not telegram_enabled():
        return
    try:
        resp = httpx.post(
            TELEGRAM_API_URL.format(token=TELEGRAM_BOT_TOKEN),
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": text[:4096],
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=10,
        )
        if resp.status_code != 200:
            logger.warning("telegram_send_failed", status_code=resp.status_code, body=resp.text[:300])
    except httpx.RequestError as exc:
        logger.warning("telegram_send_failed", error=exc)
