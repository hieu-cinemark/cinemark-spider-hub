"""Chuẩn hoá chữ Việt dùng chung: bỏ dấu + chữ thường (fold_text) và dạng slug a-z0-9 (slug_ascii).

Bản tương ứng bên cinemark-api là app/core/text.py - hai bên phải cho cùng kết quả với bộ vector ở tests/test_text.py."""

from __future__ import annotations

import re
import unicodedata


def fold_text(text: str | None) -> str:
    """Bỏ dấu tiếng Việt (đ -> d), chữ thường. Ký tự khác giữ nguyên (khoảng trắng, dấu câu...).

    Args:
        text: Văn bản đầu vào (None coi như rỗng).
    """
    decomposed = unicodedata.normalize("NFD", text or "")
    without_marks = "".join(char for char in decomposed if not unicodedata.combining(char))
    return without_marks.replace("đ", "d").replace("Đ", "D").lower()


def slug_ascii(text: str | None) -> str:
    """Bỏ dấu, chữ thường, chỉ giữ a-z0-9 - "Steven Nguyễn" -> "stevennguyen" (khớp được hashtag viết liền không dấu).

    Args:
        text: Văn bản đầu vào (None coi như rỗng).
    """
    return re.sub(r"[^a-z0-9]", "", fold_text(text))
