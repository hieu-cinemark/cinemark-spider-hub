"""YouTube (logic chép từ data-miner): đọc số, thời gian tương đối, Shorts, token trang, định tuyến job."""

import asyncio

import pytest

from social_crawler.consumer import dispatch
from social_crawler.consumer.jobs import youtube as job
from social_crawler.runtime.exit_pool import Exit
from social_crawler.spiders.youtube.comment.comment import extract_comment_count
from social_crawler.spiders.youtube.search import search
from social_crawler.spiders.youtube.utils import parse_comment_count, parse_relative_time, parse_view_count


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("426.197 lượt xem", 426197),
        ("1,7 N lượt xem", 1700),
        ("1,2 Tr lượt xem", 1_200_000),
        ("2,042", 2042),
        ("1.7K views", 1700),
        ("2 tỷ", 2_000_000_000),
        ("Không có lượt xem", 0),
        (None, 0),
        (2042, 2042),
    ],
)
def test_parse_view_count(text, expected):
    assert parse_view_count(text) == expected


def test_parse_relative_time():
    now = 1_000_000_000
    assert parse_relative_time("17 giờ trước", now) == now - 17 * 3600
    assert parse_relative_time("2 days ago", now) == now - 2 * 86400
    assert parse_relative_time("1 tháng trước (đã chỉnh sửa)", now) == now - 30 * 86400
    assert parse_relative_time("", now) is None


def _short(video_id):
    return {
        "shortsLockupViewModel": {
            "onTap": {
                "innertubeCommand": {"reelWatchEndpoint": {"videoId": video_id, "thumbnail": {"thumbnails": []}}}
            },
            "overlayMetadata": {"primaryText": {"content": "Short"}, "secondaryText": {"content": "1,2 Tr lượt xem"}},
        }
    }


def test_search_page_has_videos_and_shorts_and_main_token():
    data = {
        "contents": {
            "twoColumnSearchResultsRenderer": {
                "primaryContents": {
                    "sectionListRenderer": {
                        "contents": [
                            {
                                "itemSectionRenderer": {
                                    "contents": [
                                        {"videoRenderer": {"videoId": "v1", "title": {"runs": [{"text": "Phim"}]}}},
                                        {
                                            "gridShelfViewModel": {
                                                "contents": [_short("s1")],
                                                # Token của kệ con - không được lấy làm trang kế.
                                                "continuationCommand": {"token": "SHELF"},
                                            }
                                        },
                                    ]
                                }
                            },
                            {
                                "continuationItemRenderer": {
                                    "continuationEndpoint": {"continuationCommand": {"token": "MAIN"}}
                                }
                            },
                        ]
                    }
                }
            }
        }
    }
    videos = search._page_videos(data)
    assert [(v["video_id"], v["is_short"]) for v in videos] == [("v1", False), ("s1", True)]
    assert videos[1]["view_count"] == 1_200_000 and videos[1]["url"].endswith("/shorts/s1")
    assert search._next_token(data) == "MAIN"


def test_post_value_prefers_player_meta():
    value = job._post_value(
        {"video_id": "v1", "title": "T", "timestamp": 123, "like_count": 5, "view_count": 9, "channel_handle": "@kenh"},
        {"video_id": "v1", "published_time": "2 ngày trước", "is_short": True},
        "kw1",
        search_mode="shorts",
    )
    assert value["platform"] == "youtube" and value["keyword_id"] == "kw1"
    assert value["create_time"] == 123 and value["like_count"] == 5
    assert value["url"] == "https://www.youtube.com/shorts/v1"
    assert value["channel_url"] == "https://www.youtube.com/@kenh" and value["search_mode"] == "shorts"


@pytest.mark.parametrize(
    ("kind", "target"),
    [(None, "run_youtube_search"), ("comments", "run_youtube_comments"), ("channel_videos", "run_youtube_channel")],
)
def test_dispatch_routes_youtube(monkeypatch, kind, target):
    called = []
    for name in ("run_youtube_search", "run_youtube_comments", "run_youtube_channel"):
        monkeypatch.setattr(dispatch, name, lambda request, _n=name: called.append(_n) or asyncio.sleep(0))
    monkeypatch.setattr(dispatch, "_already_done", lambda run_id: False)
    monkeypatch.setattr(dispatch, "published_before_stop", lambda request, platform: False)
    monkeypatch.setattr(dispatch, "is_platform_draining", lambda platform: False)
    monkeypatch.setattr(dispatch, "start_task", lambda request: None)
    monkeypatch.setattr(dispatch, "finish_task", lambda request, status, **_: None)
    monkeypatch.setattr(dispatch, "_mark_done", lambda run_id: None)
    request = {"platform": "youtube", "keyword": "Mưa Đỏ", "_lane": 0}
    if kind:
        request["type"] = kind
    asyncio.run(dispatch.handle_request(request))
    assert called == [target]


def test_kafka_loop_forwards_youtube_to_lane_queues(monkeypatch):
    pushed = []

    class Cache:
        def lpush_json(self, key, value):
            pushed.append((key, value["id"]))

    monkeypatch.setattr(dispatch, "RedisCache", Cache)
    assert asyncio.run(dispatch.handle_request({"platform": "youtube", "keyword": "x", "id": 1})) is True
    assert (
        asyncio.run(dispatch.handle_request({"platform": "youtube", "type": "comments", "post_id": "v", "id": 2}))
        is True
    )
    assert pushed == [(job.SEARCH_QUEUE_KEY, 1), (job.COMMENTS_QUEUE_KEY, 2)]


def test_lane_proxy_falls_back_when_marked_bad(monkeypatch):
    monkeypatch.setattr(job, "_proxy_urls", lambda: ["http://a", "http://b"])
    monkeypatch.setattr(job, "worker_lane", lambda: 3)
    job._proxy_pool.reset()
    assert job._proxy() == "http://b"
    job.mark_proxy_bad("http://b")
    assert job._proxy() == "http://a"
    job.mark_proxy_bad("http://a")
    assert job._proxy() is None  # mọi proxy nghỉ -> IP máy
    job._proxy_pool.reset()


def test_lane_and_worker_counts_come_from_settings(monkeypatch):
    from social_crawler.consumer.jobs import public_page, threads_channel

    values = {
        "youtube_lanes": 200,
        "threads_channel_workers": 3,
        "public_pages_per_proxy": 2,
        "public_pages_workers": 0,
        "lanes_total": 16,
    }
    for module in (job, threads_channel, public_page):
        monkeypatch.setattr(module, "get_setting", values.__getitem__)
    monkeypatch.setattr(public_page, "list_public_page_proxies", lambda: [{"id": 10}, {"id": 23}])
    assert job.active_lanes() == job.MAX_LANES  # kẹp trong số làn tạo sẵn
    assert threads_channel.active_workers() == 3
    assert public_page.active_workers() == 4  # 2 proxy x 2 job (thấp hơn phần chia đều 16 // 4)
    values["public_pages_per_proxy"] = 10
    assert public_page.active_workers() == 4  # 20 theo proxy, bị phần chia đều 4 chặn lại
    values["youtube_lanes"] = 0
    assert job.active_lanes() == 4  # 0 = tự chia: 16 // 4
    values["lanes_total"] = 40
    assert job.active_lanes() == 10


def test_lane_proxy_skips_a_dead_proxy(monkeypatch):
    monkeypatch.setattr(job.time, "monotonic", lambda: 10.0)
    monkeypatch.setattr(job, "_proxy_urls", lambda: ["http://dead:1"])
    monkeypatch.setattr(job, "worker_lane", lambda: 0)
    job._proxy_pool.reset()
    job._proxy_checked.clear()

    class Dead:
        def __init__(self, **_):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def get(self, url):
            raise job.httpx.ConnectError("refused")

    monkeypatch.setattr(job.httpx, "AsyncClient", Dead)
    assert asyncio.run(job.lane_proxy()) is None  # proxy chết -> IP máy, không đứng chờ
    assert job._proxy_pool.in_cooldown(None, Exit(key="http://dead:1"))
    job._proxy_pool.reset()


def test_proxy_urls_loads_on_startup_and_refreshes_after_ttl(monkeypatch):
    now = 0.0
    calls = []
    monkeypatch.setattr(job.time, "monotonic", lambda: now)
    monkeypatch.setattr(job, "_proxy_cache", {"at": None, "urls": []})
    monkeypatch.setattr(job, "list_proxies", lambda platform: calls.append(platform) or [{"platform": "youtube"}])
    monkeypatch.setattr(job, "build_proxy_url", lambda row: "http://proxy:1")

    assert job._proxy_urls() == ["http://proxy:1"]
    now = job.PROXY_REFRESH_SECONDS - 1
    assert job._proxy_urls() == ["http://proxy:1"]
    assert calls == ["youtube"]
    now = job.PROXY_REFRESH_SECONDS
    assert job._proxy_urls() == ["http://proxy:1"]
    assert calls == ["youtube", "youtube"]


def test_lane_proxy_checks_at_startup_and_rechecks_after_ttl(monkeypatch):
    now = 0.0
    requests = []
    monkeypatch.setattr(job.time, "monotonic", lambda: now)
    monkeypatch.setattr(job, "_proxy_urls", lambda: ["http://proxy:1"])
    monkeypatch.setattr(job, "worker_lane", lambda: 0)
    job._proxy_pool.reset()
    monkeypatch.setattr(job, "_proxy_checked", {})

    class Healthy:
        def __init__(self, **_):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def get(self, url):
            requests.append(url)
            return job.httpx.Response(204)

    monkeypatch.setattr(job.httpx, "AsyncClient", Healthy)
    assert asyncio.run(job.lane_proxy()) == "http://proxy:1"
    assert len(requests) == 1
    now = job.PROXY_CHECK_SECONDS - 1
    assert asyncio.run(job.lane_proxy()) == "http://proxy:1"
    assert len(requests) == 1
    now = job.PROXY_CHECK_SECONDS
    assert asyncio.run(job.lane_proxy()) == "http://proxy:1"
    assert len(requests) == 2


def test_proxy_lease_rotates_and_holds(monkeypatch):
    """Tài khoản giữ riêng proxy trong lúc chạy; tài khoản khác lấy proxy kế tiếp; hết proxy của nền tảng thì job chờ."""
    from social_crawler.runtime import proxy_lease

    rows = [
        {
            "id": 1,
            "platform": "facebook",
            "proxy_url": "a:1",
            "username": None,
            "password": None,
            "login_use_proxy": True,
            "ip_type": "rotating",
            "provider_key": None,
            "provider_ref": None,
        },
        {
            "id": 2,
            "platform": "facebook",
            "proxy_url": "b:2",
            "username": None,
            "password": None,
            "login_use_proxy": True,
            "ip_type": "rotating",
            "provider_key": None,
            "provider_ref": None,
        },
    ]
    monkeypatch.setattr(proxy_lease, "_candidates", lambda platform, pool_id: rows)
    monkeypatch.setattr(proxy_lease, "_mark_used", lambda proxy_id: None)

    class Cache:
        def __init__(self):
            self.d = {}

        def get(self, k):
            return self.d.get(k)

        def set_nx(self, k, v, ttl):
            if k in self.d:
                return False
            self.d[k] = v
            return True

        def expire(self, k, ttl):
            pass

        def delete_if_equals(self, k, v):
            if self.d.get(k) == v:
                del self.d[k]

    cache = Cache()
    first = proxy_lease.claim("facebook", "Acc1", cache, pool_id="pool_a")
    assert first["id"] == 1
    assert (
        proxy_lease.claim("facebook", "acc1", cache, pool_id="pool_a")["id"] == 1
    )  # cùng tài khoản nhận lại đúng proxy đang giữ
    second = proxy_lease.claim("facebook", "acc2", cache, pool_id="pool_a")
    assert second["id"] == 2  # proxy thứ hai của cùng nền tảng
    assert proxy_lease.claim("facebook", "acc3", cache, pool_id="pool_a") is None  # mọi proxy đang bận -> job chờ
    proxy_lease.release(first, "acc1", cache)
    assert (
        proxy_lease.claim("facebook", "acc3", cache, pool_id="pool_a")["id"] == 1
    )  # acc1 xong -> acc3 được đôn lên ngay


# Số bình luận (InnerTube /next)


def _panel(text, key="targetId"):
    return {
        "engagementPanelSectionListRenderer": {
            key: "engagement-panel-comments-section",
            "header": {"engagementPanelTitleHeaderRenderer": {"contextualInfo": {"runs": [{"text": text}]}}},
        }
    }


def _entry_point(comment_count):
    return {
        "contents": {
            "twoColumnWatchNextResults": {
                "results": {
                    "results": {
                        "contents": [
                            {
                                "itemSectionRenderer": {
                                    "contents": [{"commentsEntryPointHeaderRenderer": {"commentCount": comment_count}}]
                                }
                            }
                        ]
                    }
                }
            }
        }
    }


def test_extract_comment_count_from_engagement_panel():
    data = {"engagementPanels": [{"engagementPanelSectionListRenderer": {"targetId": "other"}}, _panel("1,7 N")]}
    assert extract_comment_count(data) == 1700
    assert extract_comment_count({"engagementPanels": [_panel("551", key="panelIdentifier")]}) == 551


def test_extract_comment_count_from_entry_point_header():
    assert extract_comment_count(_entry_point({"simpleText": "1.234"})) == 1234
    assert extract_comment_count(_entry_point({"runs": [{"text": "1.2K"}]})) == 1200


def test_extract_comment_count_none_when_missing():
    assert extract_comment_count({}) is None
    assert (
        extract_comment_count({"engagementPanels": [{"engagementPanelSectionListRenderer": {"targetId": "x"}}]}) is None
    )
    assert extract_comment_count(_entry_point({"simpleText": "Bình luận đã bị tắt"})) is None


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("551", 551),
        ("1.2K", 1200),
        ("1,7 N", 1700),
        ("2,3 Tr", 2_300_000),
        ("1.234", 1234),
        ("1.234 N", 1_234_000),
        ("", None),
        (None, None),
        ("abc", None),
    ],
)
def test_parse_comment_count(text, expected):
    assert parse_comment_count(text) == expected


def test_post_value_comment_count_only_when_present():
    assert job._post_value({"video_id": "v1", "comment_count": 12}, {}, None)["comment_count"] == 12
    assert job._post_value({"video_id": "v1", "comment_count": 0}, {}, None)["comment_count"] == 0
    assert "comment_count" not in job._post_value({"video_id": "v1"}, {}, None)
    assert "comment_count" not in job._post_value({"video_id": "v1", "comment_count": None}, {}, None)
