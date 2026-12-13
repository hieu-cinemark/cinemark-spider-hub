"""Mỗi biến môi trường mà code đọc phải có mặt trong .env.example (dạng `TÊN=` hoặc `# TÊN=`)."""

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

# Bắt os.getenv("X"...), os.environ.get("X"...), os.environ["X"] (kể cả khi xuống dòng sau dấu mở ngoặc).
ENV_READ_PATTERN = re.compile(r"""(?:getenv|environ\.get|environ\[)\(?\s*["']([A-Z][A-Z0-9_]*)["']""")

# Biến của hệ điều hành/shell hoặc biến nội bộ do consumer tự đặt cho tiến trình con - không cần ghi vào .env.example.
ALLOWLIST = {
    "HOME",
    "PATH",
    "USER",
    "PWD",
    "TERM",
    "CRAWL_OUTCOME_FILE",
    "CRAWL_WORKER_LANE",
}


def documented_variables() -> set[str]:
    """Các tên biến có trong .env.example (kể cả dòng đã comment `# TÊN=`)."""
    text = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    return set(re.findall(r"^#?\s*([A-Z][A-Z0-9_]+)=", text, re.MULTILINE))


def test_every_env_read_is_documented():
    documented = documented_variables()
    missing = {}
    for folder in ("social_crawler", "scripts"):
        for path in (REPO_ROOT / folder).rglob("*.py"):
            text = path.read_text(encoding="utf-8")
            for name in ENV_READ_PATTERN.findall(text):
                if name in ALLOWLIST:
                    continue
                if name in documented:
                    continue
                missing.setdefault(name, str(path.relative_to(REPO_ROOT)))
    assert not missing, f"Biến môi trường code đọc nhưng thiếu trong .env.example: {missing}"
