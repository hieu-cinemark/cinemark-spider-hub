"""Vector kiểm tra core/text.py - cinemark-api app/core/text.py phải cho cùng kết quả với các cặp này."""

from __future__ import annotations

import pytest

from social_crawler.core.text import fold_text, slug_ascii

FOLD_VECTORS = [
    ("Steven Nguyễn", "steven nguyen"),
    ("Đào, phở và piano!", "dao, pho va piano!"),
    ("ĐẠI HỌC", "dai hoc"),
    ("Bò Sữa Bay", "bo sua bay"),
    ("  Mai   2024  ", "  mai   2024  "),
    ("", ""),
    (None, ""),
]

SLUG_VECTORS = [
    ("Steven Nguyễn", "stevennguyen"),
    ("Đào, phở và piano!", "daophovapiano"),
    ("Bò Sữa Bay", "bosuabay"),
    ("Mai 2024 #phim", "mai2024phim"),
    ("日本語", ""),
    ("", ""),
    (None, ""),
]


@pytest.mark.parametrize(("text", "expected"), FOLD_VECTORS)
def test_fold_text(text, expected) -> None:
    assert fold_text(text) == expected


@pytest.mark.parametrize(("text", "expected"), SLUG_VECTORS)
def test_slug_ascii(text, expected) -> None:
    assert slug_ascii(text) == expected
