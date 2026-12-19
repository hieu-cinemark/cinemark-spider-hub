import httpx

from social_crawler.clients import telegram


def test_tests_never_send_real_telegram(monkeypatch):
    """Guard của conftest (_no_real_telegram): dù `.env` / môi trường có token, test không gửi được tin thật."""

    def boom(*args, **kwargs):
        raise AssertionError("test gửi Telegram thật")

    monkeypatch.setattr(httpx, "post", boom)
    assert not telegram.telegram_enabled()
    telegram.send_telegram_message("cảnh báo thử")  # không raise = không gọi httpx.post


def test_telegram_uses_httpx_with_truncated_message(monkeypatch):
    """Giữ timeout và giới hạn nội dung của thông báo vận hành."""
    calls = []
    monkeypatch.setattr(telegram, "TELEGRAM_BOT_TOKEN", "fixture-token")
    monkeypatch.setattr(telegram, "TELEGRAM_CHAT_ID", "fixture-chat")

    def post(url, *, json, timeout):
        calls.append((url, json, timeout))
        return httpx.Response(200)

    monkeypatch.setattr(httpx, "post", post)
    telegram.send_telegram_message("a" * 4100)
    assert calls == [
        (
            "https://api.telegram.org/botfixture-token/sendMessage",
            {"chat_id": "fixture-chat", "text": "a" * 4096, "parse_mode": "HTML", "disable_web_page_preview": True},
            10,
        ),
    ]


def test_telegram_logs_transport_failure_without_raising(monkeypatch):
    """Lỗi mạng khi báo Telegram không làm lỗi tác vụ cào."""
    warnings = []
    monkeypatch.setattr(telegram, "TELEGRAM_BOT_TOKEN", "fixture-token")
    monkeypatch.setattr(telegram, "TELEGRAM_CHAT_ID", "fixture-chat")

    def post(*args, **kwargs):
        raise httpx.ConnectError("offline")

    monkeypatch.setattr(httpx, "post", post)
    monkeypatch.setattr(telegram.logger, "warning", lambda event, **fields: warnings.append((event, fields)))
    telegram.send_telegram_message("cảnh báo thử")
    assert warnings[0][0] == "telegram_send_failed"
    assert isinstance(warnings[0][1]["error"], httpx.ConnectError)
