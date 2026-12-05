"""YouTube tìm kiếm chữ: dừng bộ lọc khi gặp 10 video rác liên tiếp (đếm lại khi gặp video hợp lệ); hashtag không lọc rác."""

import asyncio

from social_crawler.consumer.jobs import youtube as job


def _video(video_id, title="Karaoke nhạc nền"):
    return {"video_id": video_id, "title": title, "description_snippet": ""}


def _good(video_id):
    return _video(video_id, "Review phim Đất Đỏ")


def test_junk_dropped_and_not_tripped_below_limit():
    junk = job.ConsecutiveJunk("Đất Đỏ", None, limit=10)
    kept = junk.filter([_video("a"), _good("b"), _video("c")])
    assert [v["video_id"] for v in kept] == ["b"]
    assert not junk.tripped


def test_trips_at_ten_consecutive_junk():
    junk = job.ConsecutiveJunk("Đất Đỏ", None, limit=10)
    kept = junk.filter([_good("g")] + [_video(f"j{i}") for i in range(9)] + [_good("late")])
    assert [v["video_id"] for v in kept] == ["g", "late"]  # 9 rác rồi hợp lệ: chưa dừng
    assert not junk.tripped
    kept = junk.filter([_video(f"k{i}") for i in range(10)] + [_good("after")])
    assert kept == [] and junk.tripped  # video sau video rác thứ 10 bị bỏ


def test_streak_resets_on_valid_video():
    junk = job.ConsecutiveJunk("Đất Đỏ", None, limit=10)
    page = [_video(f"a{i}") for i in range(9)] + [_good("g")] + [_video(f"b{i}") for i in range(9)]
    junk.filter(page)
    assert not junk.tripped
    assert junk.streak == 9


def test_movie_title_in_match_terms_counts_as_valid():
    junk = job.ConsecutiveJunk("#datdo", '["Đất Đỏ"]', limit=3)
    assert len(junk.filter([_good("a"), _video("b")])) == 1


def test_limit_zero_disables_rule():
    junk = job.ConsecutiveJunk("Đất Đỏ", None, limit=0)
    assert junk.filter([_video(f"j{i}") for i in range(30)]) == []
    assert not junk.tripped


class _Cache:
    def set(self, *a, **k):
        pass

    def delete(self, *a, **k):
        pass


class _Kafka:
    async def start(self):
        pass

    async def stop(self):
        pass


def _run_search(monkeypatch, keyword, pages):
    sent: list[str] = []
    pulled = {"pages": 0}

    async def fake_pages():
        for number, videos in enumerate(pages, start=1):
            pulled["pages"] = number
            yield number, videos

    async def no_proxy():
        return None

    async def fake_publish(cache, kafka, videos, keyword_id, **extra):
        sent.extend(v["video_id"] for v in videos)
        return len(videos)

    monkeypatch.setattr(job, "RedisCache", _Cache)
    monkeypatch.setattr(job, "KafkaPublisher", _Kafka)
    monkeypatch.setattr(
        job, "get_setting", lambda key: {"youtube_search_pages": 30, "youtube_filter_concurrency": 2}[key]
    )
    monkeypatch.setattr(job, "lane_proxy", no_proxy)
    monkeypatch.setattr(job, "_publish_videos", fake_publish)
    monkeypatch.setattr(job, "_stopped", lambda run_id: False)
    monkeypatch.setattr(job, "search_sources", lambda *a, **k: {"relevance": fake_pages})
    asyncio.run(job.run_youtube_search({"keyword": keyword, "keyword_id": "k1"}))
    return sent, pulled["pages"]


def test_search_stops_paging_after_ten_junk(monkeypatch):
    pages = [[_good("g1")] + [_video(f"a{i}") for i in range(5)]] + [
        [_video(f"p{n}_{i}") for i in range(5)] for n in range(2, 6)
    ]
    sent, pulled = _run_search(monkeypatch, "Đất Đỏ", pages)
    assert sent == ["g1"]  # bài rác không được gửi
    assert pulled == 2  # 5 rác ở trang 1 + 5 ở trang 2 = 10 -> dừng, không lật tiếp


def test_hashtag_source_is_not_junk_filtered(monkeypatch):
    pages = [[_video(f"h{i}") for i in range(12)]]
    sent, _ = _run_search(monkeypatch, "#datdo", pages)
    assert len(sent) == 12
