"""Trả tay danh sách "đang chạy" của MỘT instance về hàng đợi (làn ưu tiên và hàng đợi rảnh).

Làn ưu tiên / hàng đợi rảnh giữ job đang chạy ở `crawl_priority:<nền tảng>:processing:<instance>` và
`crawl_idle:<nền tảng>:processing:<instance>`. Khi tên instance đổi (hostname đổi, CRAWLER_INSTANCE_ID đổi) danh sách cũ thành mồ côi;
consumer chỉ trả danh sách của chính nó nên cần chạy script này để trả danh sách đó.

    .venv/bin/python -m scripts.recover_processing <instance_id>            # mặc định: chỉ liệt kê (dry-run)
    .venv/bin/python -m scripts.recover_processing <instance_id> --apply    # thật sự trả về hàng đợi

CHỈ chạy khi chắc instance đó không còn chạy (nếu không, job đang chạy ở đó sẽ chạy trùng). Redis lấy từ biến môi trường REDIS_*
như consumer.
"""

from __future__ import annotations

import argparse
import sys

from social_crawler.clients.redis import RedisCache
from social_crawler.consumer.queues import (
    IDLE_LEGACY_PROCESSING_KEY_TMPL,
    IDLE_QUEUE_KEY_TMPL,
    PRIORITY_LEGACY_PROCESSING_KEY_TMPL,
    PRIORITY_QUEUE_KEY_TMPL,
)
from social_crawler.core import env  # noqa: F401 - nạp .env
from social_crawler.runtime.job_queue import JobQueue

PLATFORMS = ("facebook", "threads", "tiktok", "youtube")


def lists_for(instance: str) -> list[tuple[str, str]]:
    """Các cặp (hàng đợi, danh sách processing) của `instance` cho mọi nền tảng."""
    pairs: list[tuple[str, str]] = []
    for platform in PLATFORMS:
        pairs.append(
            (
                PRIORITY_QUEUE_KEY_TMPL.format(platform=platform),
                f"{PRIORITY_LEGACY_PROCESSING_KEY_TMPL.format(platform=platform)}:{instance}",
            )
        )
        pairs.append(
            (
                IDLE_QUEUE_KEY_TMPL.format(platform=platform),
                f"{IDLE_LEGACY_PROCESSING_KEY_TMPL.format(platform=platform)}:{instance}",
            )
        )
    return pairs


def run(instance: str, cache: RedisCache, *, apply: bool) -> int:
    """In (và nếu `apply`, thực hiện) việc trả các danh sách processing của `instance`. Trả tổng số mục."""
    total = 0
    for queue_key, processing_key in lists_for(instance):
        count = cache.list_length(processing_key)
        if not count:
            continue
        total += count
        if apply:
            moved = JobQueue(queue_key, processing_key).recover(cache)
            print(f"requeued {moved} item(s): {processing_key} -> {queue_key}")
        else:
            print(f"[DRY-RUN] would requeue {count} item(s): {processing_key} -> {queue_key}")
    if total == 0:
        print(f"nothing to recover for instance {instance!r}")
    return total


def main(argv: list[str] | None = None) -> int:
    """Điểm vào dòng lệnh.

    Args:
        argv: Danh sách đối số dòng lệnh (mặc định `None`).
    """
    parser = argparse.ArgumentParser(description="Requeue the processing lists of one crawler instance.")
    parser.add_argument(
        "instance", help="instance id whose processing lists to requeue (CRAWLER_INSTANCE_ID or hostname)"
    )
    parser.add_argument("--apply", action="store_true", help="really move the items (default is dry-run)")
    args = parser.parse_args(argv)
    run(args.instance.strip(), RedisCache(), apply=args.apply)
    return 0


if __name__ == "__main__":
    sys.exit(main())
