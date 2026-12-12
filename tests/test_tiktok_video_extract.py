"""extract_video của TikTok: trường mới author_sec_uid / music_author và hashtag dự phòng từ textExtra cấp cao nhất."""

from social_crawler.spiders.tiktok.features.hashtag_search.extract import extract_video


def _item(**overrides):
    item = {
        "id": "123",
        "desc": "caption",
        "author": {"id": "1", "uniqueId": "someone", "secUid": "MS4wLjABAAAAexample"},
        "music": {"title": "original sound", "authorName": "Some Artist"},
        "stats": {},
        "video": {},
    }
    item.update(overrides)
    return item


def test_extracts_author_sec_uid_and_music_author():
    video = extract_video(_item())

    assert video["author_sec_uid"] == "MS4wLjABAAAAexample"
    assert video["music_author"] == "Some Artist"


def test_missing_new_fields_are_none():
    video = extract_video({"id": "9"})

    assert video["author_sec_uid"] is None
    assert video["music_author"] is None


def test_hashtags_prefer_contents_text_extra():
    item = _item(
        contents=[{"textExtra": [{"hashtagName": "from_contents"}]}],
        textExtra=[{"hashtagName": "from_top"}],
    )

    assert extract_video(item)["hashtags"] == ["from_contents"]


def test_hashtags_fall_back_to_top_level_text_extra():
    item = _item(
        contents=[{"textExtra": []}],
        textExtra=[{"hashtagName": "from_top"}, {"userUniqueId": "mention"}],
    )

    assert extract_video(item)["hashtags"] == ["from_top"]
