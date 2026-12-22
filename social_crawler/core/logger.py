"""Cấu hình structlog cho spider-hub.

Hợp đồng log dùng chung với cinemark-api (app/core/logging.py bên đó cài đặt cùng hợp
đồng này - giữ hai bên đồng bộ):

  - Mọi dòng đều có: timestamp (ISO 8601, UTC), level, event, service, logger (tên
    module), cộng với mọi context đã bind (run_id ở đây, request_id ở cinemark-api).
  - event là mã snake_case cố định ("proxy_degraded"), không bao giờ là một câu được ghép chuỗi - phần thay
    đổi đặt vào các trường key=value. Câu tiếng Việt cho người đọc nằm ở core/log_messages.py và được logger
    thêm vào mọi dòng (trường `msg`; ở console nằm ngay sau mã sự kiện). Log mặc định là tiếng Việt.
  - Lỗi dùng cùng các key ở mọi nơi: error (nội dung thông báo), error_type (tên class
    exception), error_code (mã cấp app, khi có). Truyền chính object exception vào
    error= sẽ tự điền cả error lẫn error_type (xem _normalize_error_fields); các alias
    cũ exc=/err= cũng được gộp vào error= theo cách đó.
  - LOG_FORMAT=console (mặc định) in mỗi event một dòng dễ đọc; LOG_FORMAT=json in mỗi
    dòng một object JSON để chuyển log đi nơi khác. Chỉ có màu khi ghi ra terminal thật
    - file log không bao giờ có mã escape ANSI.
  - LOG_LEVEL (mặc định info) lọc bỏ các mức thấp hơn.
  - LOG_COLOR=1/0 ép bật/tắt màu (mặc định: chỉ khi in ra terminal thật).

Phần riêng của spider-hub bên trên hợp đồng: trường platform (facebook/threads/tiktok/
system, suy ra từ đường dẫn module gọi log) và chuyển tiếp sang Telegram các event
warning/error/critical (hoặc telegram=True).
"""

from __future__ import annotations

import html
import logging
import os
import queue
import re
import sys
import threading
from typing import Any

import structlog

import social_crawler.core.env  # noqa: F401 - LOG_LEVEL/LOG_FORMAT có thể nằm trong .env
from social_crawler.core.log_messages import describe

SERVICE_NAME = "spider-hub"

_configured = False

# Độ dài tối đa của trường `error` trong một dòng log (một mức chung cho mọi chỗ gọi).
_ERROR_MAX_CHARS = 300

_TELEGRAM_AUTO_LEVELS = ("warning", "error", "critical")
_TELEGRAM_SERVICE_MODULE = "social_crawler.clients.telegram"

# Một worker nền duy nhất (không phải mỗi event log một OS thread mới) xả hàng đợi này -
# không có nó, một loạt log thử lại/lỗi (ví dụ mọi lần thử trong lúc Facebook sập, trên
# nhiều request đang chạy) sẽ sinh ra nhiều thread đồng thời, mỗi cái giữ một lời gọi HTTP
# Telegram chặn, đúng lúc tiến trình đang chịu tải.
_telegram_queue: queue.Queue[str] = queue.Queue()
_telegram_worker_started = False
_telegram_worker_lock = threading.Lock()


def _telegram_worker() -> None:
    """Gửi lần lượt các cảnh báo Telegram từ hàng đợi của tiến trình."""
    from social_crawler.clients.telegram import send_telegram_message

    while True:
        text = _telegram_queue.get()
        try:
            send_telegram_message(text)
        except Exception as exc:  # noqa: BLE001
            # Ghi thẳng ra stderr để sự cố gửi tin không được đưa lại vào hàng đợi.
            print(
                f"telegram_worker_crashed  ·  Không gửi được cảnh báo Telegram  "
                f"error_type={type(exc).__name__} error={_clean_log_value(exc)!r}",
                file=sys.stderr,
            )
        finally:
            _telegram_queue.task_done()


def _ensure_telegram_worker() -> None:
    """Khởi động luồng gửi Telegram một lần cho cả tiến trình."""
    global _telegram_worker_started
    if _telegram_worker_started:
        return
    with _telegram_worker_lock:
        if _telegram_worker_started:
            return
        threading.Thread(target=_telegram_worker, daemon=True).start()
        _telegram_worker_started = True


def _platform(module_name: str) -> str:
    """Suy ra nền tảng từ tên module phát sinh log.

    Args:
        module_name: Tên module Python đầy đủ.

    Returns:
        Thành phần sau `spiders` hoặc `system` cho module dùng chung.
    """
    parts = module_name.split(".")
    if "spiders" in parts:
        idx = parts.index("spiders")
        if idx + 1 < len(parts):
            return parts[idx + 1]
    return "system"


def _add_service_fields(_logger, _method_name, event_dict):
    """Các trường service/logger/platform - xem hợp đồng trong docstring module. Đọc (nhưng
    không lấy đi) _module, thứ mà _telegram_processor vẫn cần sau đó."""
    module_name = event_dict.get("_module", "")
    event_dict.setdefault("service", SERVICE_NAME)
    if module_name:
        event_dict.setdefault("logger", module_name)
    event_dict.setdefault("platform", _platform(module_name))
    return event_dict


def _normalize_error_fields(_logger, _method_name, event_dict):
    """Chuẩn hoá trường lỗi cho mọi dòng log: gộp alias cũ exc=/err= vào error=; truyền exception vào error= thì tự điền
    error (nội dung, hoặc tên class khi rỗng), error_type (tên class) và error_code (thuộc tính `code` kiểu str của lỗi
    ứng dụng, nếu có); cắt error quá dài ở _ERROR_MAX_CHARS. Chỗ gọi chỉ cần viết `error=exc`."""
    for alias in ("exc", "err"):
        if alias in event_dict and "error" not in event_dict:
            event_dict["error"] = event_dict.pop(alias)
    error = event_dict.get("error")
    if isinstance(error, BaseException):
        event_dict.setdefault("error_type", type(error).__name__)
        code = getattr(error, "code", None)
        if isinstance(code, str):
            event_dict.setdefault("error_code", code)
        error = str(error) or type(error).__name__
    if isinstance(error, str):
        event_dict["error"] = error if len(error) <= _ERROR_MAX_CHARS else error[:_ERROR_MAX_CHARS] + "…"
    return event_dict


# Trường nhạy cảm che theo TÊN khoá (không phân biệt hoa thường, "-" coi như "_"), áp cho mọi cấp lồng nhau kể cả trong `request`.
_SENSITIVE_KEYS = {
    "cookie",
    "cookies",
    "set_cookie",
    "password",
    "passwd",
    "totp",
    "totp_secret",
    "token",
    "access_token",
    "refresh_token",
    "email_password",
    "api_key",
    "apikey",
    "authorization",
    "proxy_authorization",
    "secret",
    "client_secret",
}
_SENSITIVE_SUFFIXES = ("_token", "_password", "_secret", "_api_key")
_REDACTED = "***"
_REDACT_MAX_DEPTH = 8
# user:pass@ trong URL (proxy_url...): giữ scheme và host, bỏ phần đăng nhập.
_URL_CREDENTIALS_RE = re.compile(r"(\b[a-zA-Z][a-zA-Z0-9+.-]*://)[^/\s@:]+:[^/\s@]*@")


def _is_sensitive_key(key: object) -> bool:
    """True khi tên khoá thuộc nhóm bí mật (cookie, mật khẩu, token, khoá API...)."""
    name = str(key).strip().lower().replace("-", "_")
    if name in _SENSITIVE_KEYS:
        return True
    return name.endswith(_SENSITIVE_SUFFIXES)


def _redact_value(value: Any, depth: int = 0) -> Any:
    """Bản sao của `value` đã che: khoá nhạy cảm (đệ quy qua dict/list/tuple) thành "***", chuỗi có user:pass@ trong URL bị bỏ phần
    đăng nhập. Không sửa đối tượng gốc."""
    if isinstance(value, str):
        return _URL_CREDENTIALS_RE.sub(r"\1" + _REDACTED + "@", value)
    if depth >= _REDACT_MAX_DEPTH:
        return value
    if isinstance(value, dict):
        redacted: dict[Any, Any] = {}
        for key, item in value.items():
            if _is_sensitive_key(key) and item not in (None, ""):
                redacted[key] = _REDACTED
            else:
                redacted[key] = _redact_value(item, depth + 1)
        return redacted
    if isinstance(value, (list, tuple)):
        items = [_redact_value(item, depth + 1) for item in value]
        if isinstance(value, tuple):
            return tuple(items)
        return items
    return value


def _redact_secrets(_logger, _method_name, event_dict):
    """Che trường nhạy cảm theo tên khoá trước khi log ra console/file/JSON và trước khi chuyển sang Telegram."""
    for key in list(event_dict):
        if key in ("event", "msg", "timestamp", "level", "service", "logger", "platform", "_module"):
            continue
        if _is_sensitive_key(key) and event_dict[key] not in (None, ""):
            event_dict[key] = _REDACTED
        else:
            event_dict[key] = _redact_value(event_dict[key])
    return event_dict


def _add_vietnamese_message(_logger, _method_name, event_dict):
    """Thêm câu tiếng Việt của sự kiện (danh mục core/log_messages.py) vào trường `msg`. Mã `event` giữ nguyên."""
    event = event_dict.get("event")
    if isinstance(event, str):
        event_dict["msg"] = describe(event)
    return event_dict


def _inline_message_for_console(_logger, _method_name, event_dict):
    """Giữ mã sự kiện ở đầu dòng để bộ đọc nhật ký nhận diện được."""
    msg = event_dict.pop("msg", None)
    event = event_dict.get("event")
    if msg and msg != event:
        event_dict["event"] = f"{event}  ·  {msg}"
    return event_dict


_SECRET_QUERY_RE = re.compile(r"([?&](?:key|token|api_key|access_token)=)[^&\s'\"]+", re.IGNORECASE)
_MDN_HELP_RE = re.compile(r"\s*For more information check:\s*https?://\S+", re.IGNORECASE)


def _clean_log_value(value: object) -> str:
    """Rút gọn văn bản chẩn đoán của cảnh báo Telegram.

    Args:
        value: Giá trị ghi trong trường log.

    Returns:
        Chuỗi một dòng đã che các tham số bí mật đã biết.
    """
    text = _MDN_HELP_RE.sub("", str(value))
    text = _SECRET_QUERY_RE.sub(r"\1***", text)
    text = " ".join(text.split())
    return text[:160] + ("…" if len(text) > 160 else "")


_VI_STATUS_BY_LEVEL = {
    "warning": "⚠️ Cảnh báo",
    "error": "🚨 Thất bại",
    "critical": "🔥 Nghiêm trọng",
    "info": "✅ Thành công",
}

_FIELD_LABELS = {
    "proxy_url": "Proxy",
    "proxy": "Proxy",
    "exit": "Lối thoát",
    "account": "Tài khoản",
    "handle": "Kênh",
    "post_id": "Bài viết",
    "video_id": "Video",
    "keyword": "Từ khoá",
    "query": "Truy vấn",
    "status_code": "Mã HTTP",
    "consecutive_failures": "Lỗi liên tiếp",
    "error": "Lỗi",
    "error_type": "Loại lỗi",
    "hint": "Gợi ý",
}


_CODE_FIELDS = {
    "proxy_url",
    "proxy",
    "exit",
    "account",
    "handle",
    "post_id",
    "video_id",
    "status_code",
    "error_type",
    "error_code",
    "consecutive_failures",
    "request_id",
    "run_id",
}
_QUOTE_FIELDS = {"error", "hint"}


def _telegram_processor(_logger, method_name, event_dict):
    """Chuyển tiếp các event warning/error/critical, cộng mọi event được đánh dấu rõ
    telegram=True, sang Telegram theo từng khối HTML có icon, màu khối và xuống dòng rõ ràng."""
    module_name = event_dict.pop("_module", "")
    wants_telegram = event_dict.pop("telegram", False)
    is_auto_level = method_name in _TELEGRAM_AUTO_LEVELS

    if (is_auto_level or wants_telegram) and module_name != _TELEGRAM_SERVICE_MODULE:
        event_name = event_dict.get("event", "")
        msg = event_dict.get("msg")
        what = msg if msg and msg != event_name else event_name
        platform = str(event_dict.get("platform", "system")).capitalize()
        status = _VI_STATUS_BY_LEVEL.get(method_name, "ℹ️ Thông báo")
        lines = [
            f"<b>{html.escape(status)}</b> · <code>{html.escape(platform)}</code>",
            "",
            f"📝 <b>Nội dung:</b> {html.escape(str(what))}",
        ]
        skip = {"event", "msg", "timestamp", "level", "service", "logger", "platform"}
        detail_lines: list[str] = []
        for key, value in event_dict.items():
            if key in skip:
                continue
            label = html.escape(str(_FIELD_LABELS.get(key, key)))
            cleaned = html.escape(_clean_log_value(value))
            if key in _QUOTE_FIELDS:
                detail_lines.append(f"• <b>{label}:</b>\n<blockquote>{cleaned}</blockquote>")
            elif key in _CODE_FIELDS:
                detail_lines.append(f"• <b>{label}:</b> <code>{cleaned}</code>")
            else:
                detail_lines.append(f"• <b>{label}:</b> {cleaned}")
        if detail_lines:
            lines.append("")
            lines.extend(detail_lines)
        _ensure_telegram_worker()
        _telegram_queue.put("\n".join(lines))
    return event_dict


_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
# Trang Nhật ký của dashboard chỉ đọc vài trăm dòng cuối - 20MB là dư, bản .1 giữ lượt trước.
_LOG_FILE_MAX_BYTES = 20 * 1024 * 1024


class _TeeStream:
    """Đích ghi của PrintLogger: luôn ghi ra stdout, và thêm vào file (đã bỏ mã màu ANSI)
    sau khi enable_file_logging() được gọi. Cùng cách làm với app/core/logging.py của
    cinemark-api. Xoay file khi vượt _LOG_FILE_MAX_BYTES."""

    def __init__(self) -> None:
        """Khởi tạo `_TeeStream`."""
        self._lock = threading.Lock()
        self._path: str | None = None
        self._file = None

    @property
    def enabled(self) -> bool:
        return self._file is not None

    def attach(self, path: str) -> None:
        """Mở tệp để ghi thêm và thay đích ghi dưới khoá của luồng.

        Args:
            path: Đường dẫn của tệp đích.
        """
        with self._lock:
            if self._file is not None:
                self._file.close()
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            self._path = path
            self._file = open(path, "a", encoding="utf-8")  # noqa: SIM115 - sống cùng tiến trình

    def write(self, text: str) -> int:
        """Ghi văn bản ra stdout và tệp nếu đã gắn đích ghi.

        Args:
            text: Dòng log, có thể chứa mã màu ANSI.

        Returns:
            Số ký tự của văn bản đầu vào.
        """
        sys.stdout.write(text)
        if self._file is not None:
            with self._lock:
                self._file.write(_ANSI_RE.sub("", text))
        return len(text)

    def flush(self) -> None:
        """Đẩy bộ đệm ra đích ghi và xoay tệp khi vượt ngưỡng kích thước."""
        sys.stdout.flush()
        if self._file is None:
            return
        with self._lock:
            self._file.flush()
            try:
                if self._path and os.path.getsize(self._path) > _LOG_FILE_MAX_BYTES:
                    self._file.close()
                    os.replace(self._path, f"{self._path}.1")
                    self._file = open(self._path, "a", encoding="utf-8")  # noqa: SIM115
            except OSError:
                pass  # xoay file lỗi thì ghi tiếp file hiện tại; không log được vì chính logger đang chạy


_tee = _TeeStream()


def enable_file_logging(path: str) -> None:
    """Ghi log vào tệp và stdout qua cùng một logger.

    Args:
        path: Đường dẫn tệp nhật ký. Thư mục cha được tạo khi cần.

    Raises:
        OSError: Khi không thể mở tệp hoặc tạo thư mục đích.
    """
    _configure_once()
    _tee.attach(path)


def file_logging_enabled() -> bool:
    """Kiểm tra tiến trình đã gắn tệp nhận log hay chưa."""
    return _tee.enabled


def write_passthrough(text: str) -> None:
    """Chuyển tiếp log đã định dạng từ tiến trình con đến các đích ghi của tiến trình hiện tại.

    Args:
        text: Văn bản log gốc, gồm cả ký tự xuống dòng.
    """
    _tee.write(text)
    _tee.flush()


def _use_colors() -> bool:
    """LOG_COLOR=1/0 ép bật/tắt màu; không đặt thì chỉ có màu khi stdout là terminal thật.
    crawl_request_consumer đặt LOG_COLOR=1 cho tiến trình con khi chính nó đang in ra
    terminal: output con đi qua pipe (không phải TTY) nên nếu không sẽ mất màu. File log vẫn
    sạch vì _TeeStream bỏ mã ANSI trước khi ghi."""
    forced = os.getenv("LOG_COLOR", "").strip().lower()
    if forced in ("1", "true", "yes"):
        return True
    if forced in ("0", "false", "no"):
        return False
    return sys.stdout.isatty()


_LEVEL_STYLES = {
    "debug": ("\x1b[36m", "🔍 DEBUG"),
    "info": ("\x1b[32m", "ℹ️ INFO "),
    "warning": ("\x1b[33m", "⚠️ WARN "),
    "error": ("\x1b[31m", "🚨 ERROR"),
    "critical": ("\x1b[1;31m", "🔥 CRIT "),
}
_META_FIELDS = {"service", "logger", "run_id", "request_id"}
_ERROR_FIELDS = {"error", "error_type", "error_code"}


class _ColoredConsoleRenderer:
    """Render log ra console có màu ANSI theo mức độ, xuống dòng từng trường để dễ đọc."""

    def __init__(self, *, colors: bool) -> None:
        self._colors = colors

    def _paint(self, code: str, text: str) -> str:
        return f"{code}{text}\x1b[0m" if self._colors else text

    def __call__(self, _logger, _method_name: str, event_dict: dict) -> str:
        data = dict(event_dict)
        ts = str(data.pop("timestamp", ""))
        level = str(data.pop("level", "info")).lower()
        platform = str(data.pop("platform", ""))
        event = str(data.pop("event", ""))
        msg = data.pop("msg", None)
        exc = data.pop("exception", None)
        stack = data.pop("stack", None)

        level_color, level_badge = _LEVEL_STYLES.get(level, ("\x1b[37m", level.upper()))
        header_parts = [
            self._paint("\x1b[2m", ts),
            self._paint(level_color, level_badge),
        ]
        if platform:
            header_parts.append(self._paint("\x1b[35m", f"[{platform}]"))
        event_text = self._paint("\x1b[1;97m", event)
        if msg and msg != event:
            event_text = f"{event_text}  ·  {self._paint('\x1b[36m', str(msg))}"
        header_parts.append(event_text)

        lines = [" ".join(header_parts)]
        meta_parts: list[str] = []
        for key, value in data.items():
            if key in _META_FIELDS:
                meta_parts.append(f"{key}={value}")
                continue
            if key in _ERROR_FIELDS:
                k_text = self._paint("\x1b[31m", f"{key:<12}")
                v_text = self._paint("\x1b[91m", str(value))
            elif key == "hint":
                k_text = self._paint("\x1b[33m", f"{key:<12}")
                v_text = self._paint("\x1b[33m", str(value))
            else:
                k_text = self._paint("\x1b[36m", f"{key:<12}")
                v_text = str(value)
            lines.append(f"    {k_text} = {v_text}")
        if meta_parts:
            lines.append(f"    {self._paint('\x1b[2m', ' · '.join(meta_parts))}")
        if stack:
            lines.append(self._paint("\x1b[2m", str(stack)))
        if exc:
            lines.append(self._paint("\x1b[31m", str(exc)))
        return "\n".join(lines)


def _json_traceback_renderer():
    """Traceback dạng dict cho log JSON, KHÔNG kèm biến cục bộ: mặc định của structlog (show_locals=True) in cả cookie / mật khẩu
    đang nằm trong biến của hàm, lọt qua bước che bí mật."""
    return structlog.processors.ExceptionRenderer(structlog.tracebacks.ExceptionDictTransformer(show_locals=False))


def _configure_once() -> None:
    """Cấu hình structlog từ thiết lập của tiến trình ở lần ghi log đầu tiên."""
    global _configured
    if _configured:
        return
    _configured = True

    level = logging.getLevelNamesMapping().get(os.getenv("LOG_LEVEL", "info").upper(), logging.INFO)
    as_json = os.getenv("LOG_FORMAT", "console").lower() == "json"
    renderer = (
        structlog.processors.JSONRenderer(ensure_ascii=False)
        if as_json
        else _ColoredConsoleRenderer(colors=_use_colors())
    )

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            _add_service_fields,
            _normalize_error_fields,
            _redact_secrets,
            _add_vietnamese_message,
            structlog.processors.StackInfoRenderer(),
            _json_traceback_renderer() if as_json else structlog.processors.format_exc_info,
            _telegram_processor,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        logger_factory=structlog.PrintLoggerFactory(file=_tee),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str) -> structlog.typing.FilteringBoundLogger:
    """Tạo logger gắn với tên module gọi.

    Args:
        name: Tên module, thường truyền `__name__`.

    Returns:
        Logger đã có ngữ cảnh module và áp dụng mức log của tiến trình.
    """
    _configure_once()
    return structlog.get_logger(name).bind(_module=name)


def bind_run_id(run_id: str) -> None:
    """Gắn mã lượt chạy vào ngữ cảnh log của tiến trình con.

    Args:
        run_id: Mã do tiến trình cha truyền vào để ghép các dòng log với đúng lượt chạy.
    """
    structlog.contextvars.bind_contextvars(run_id=run_id)
