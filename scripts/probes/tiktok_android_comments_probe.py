"""Thử nghiệm: endpoint bình luận TikTok có trả dữ liệu cho request kiểu "app Android" hay không, khi ký bằng signer 5.3.2
của spider-hub, KHÔNG proxy, KHÔNG đăng nhập, KHÔNG warm-up. Nếu có thì job comment có thể bỏ lease proxy US.

Chỉ đọc, ẩn danh: không cookie tài khoản, không Redis/D1/Kafka. Chỉ import signer (social_crawler/spiders/tiktok/signature/*)
và hằng số - không import TikTokClient vì nó kéo theo Redis/DB/proxy. Tổng ~14 request, nghỉ 2-3s giữa các request.

    TELEGRAM_BOT_TOKEN= TELEGRAM_CHAT_ID= .venv/bin/python scripts/probes/tiktok_android_comments_probe.py --video-id 7670822924022074645

Biến thể:
  A  tham số + UA Android, ký Dynosaur + Gnarly (5.3.2), msToken giả, không proxy
  B  như A nhưng không X-Dynosaur (giống data-miner)
  C  như A nhưng msToken thật lấy từ GET https://www.tiktok.com/ (không proxy)
  D  đối chứng: tham số web của spider-hub (STATIC_PARAMS, chrome146, Dynosaur+Gnarly), danh tính synthetic, msToken từ GET trang chủ.
     Không dùng TikTokClient thật (cần proxy provider + Redis), nên đây chỉ là mô phỏng đường web, không qua proxy.
"""

from __future__ import annotations

import argparse
import random
import string
import sys
import time
from pathlib import Path
from urllib.parse import quote, urlencode

from curl_cffi import requests as cr

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from social_crawler.constants.tiktok import (
    COMMENT_ITEM_LIST_URL,
    COMMENT_REPLY_LIST_URL,
    CURL_CFFI_IMPERSONATE_TARGET,
    CURL_CFFI_UA,
    STATIC_PARAMS,
    STATIC_X_BOGUS,
)
from social_crawler.spiders.tiktok.signature.dynosaur import get_X_Dynosaur
from social_crawler.spiders.tiktok.signature.gnarly import get_X_Gnarly

DEFAULT_VIDEO_ID = "7670822924022074645"  # ví dụ trong docstring comments.py
ANDROID_UA = "com.zhiliaoapp.musically/2022900000 (Linux; U; Android 13; en; SM-G991B; Build/TP1A.220624.014)"
ANDROID_IMPERSONATE = "chrome131_android"
HOME_URL = "https://www.tiktok.com/"
COUNT = "20"  # số comment mỗi trang, đổi bằng --count


def fake_ms_token(length: int = 107) -> str:
    chars = string.ascii_letters + string.digits + "_-"
    return "".join(random.choice(chars) for _ in range(length))


def fake_id() -> str:
    return "7" + "".join(random.choice(string.digits) for _ in range(18))


def pause() -> None:
    time.sleep(random.uniform(2.0, 3.0))


def android_params(video_id: str, cursor: int, comment_id: str = "") -> dict[str, str]:
    """Bộ tham số kiểu data-miner (_get_mobile_params + _mobile_comment_params).

    Args:
        video_id: Mã định danh video.
        cursor: Con trỏ để tiếp tục từ lần đọc trước.
        comment_id: Mã định danh bình luận (mặc định `''`).
    """
    params = {
        "aid": "1233",
        "app_name": "tiktok_web",
        "channel": "tiktok_web",
        "device_id": fake_id(),
        "odinId": fake_id(),
        "device_platform": "android",
        "device_type": "web_h265",
        "os": "android",
        "WebIdLastTime": str(int(time.time())),
        "region": "VN",
        "priority_region": "VN",
        "language": "vi",
        "app_language": "vi",
        "webcast_language": "vi",
        "browser_language": "vi-VN",
        "browser_name": "Mozilla",
        "browser_online": "true",
        "browser_platform": "Linux armv81",
        "cookie_enabled": "true",
        "focus_state": "true",
        "is_fullscreen": "false",
        "is_page_visible": "true",
        "screen_width": "390",
        "screen_height": "844",
        "data_collection_enabled": "true",
        "history_len": "3",
        "referer": "",
        "tz_name": "Asia/Ho_Chi_Minh",
        "aweme_id": video_id,
        "item_id": video_id,
        "count": COUNT,
        "cursor": str(cursor),
        "version_code": "290000",
        "from_page": "video",
        "user_is_login": "false",
    }
    if comment_id:
        params["comment_id"] = comment_id
    return params


def web_params(video_id: str, cursor: int, comment_id: str = "") -> dict[str, str]:
    """Tham số web của spider-hub (giống TikTokCommentClient + TikTokClient._request_once), danh tính synthetic.

    Args:
        video_id: Mã định danh video.
        cursor: Con trỏ để tiếp tục từ lần đọc trước.
        comment_id: Mã định danh bình luận (mặc định `''`).
    """
    referer = f"https://www.tiktok.com/@_/video/{video_id}"
    params = {
        **STATIC_PARAMS,
        "referer": referer,
        "root_referer": referer,
        "count": COUNT,
        "cursor": str(cursor),
        "from_page": "video",
        "current_region": "VN",
        "WebIdLastTime": str(int(time.time())),
        "device_id": fake_id(),
        "odinId": fake_id(),
        "user_is_login": "false",
    }
    if comment_id:
        params["comment_id"] = comment_id
        params["item_id"] = video_id
    else:
        params["aweme_id"] = video_id
        params["enter_from"] = "tiktok_web"
        params["is_non_personalized"] = "false"
    return params


def sign_url(endpoint: str, params: dict[str, str], ua: str, ms_token: str, use_dynosaur: bool, referer: str) -> str:
    """Ký đúng thứ tự của TikTokClient._request_once: base sắp chữ cái (không msToken) -> Dynosaur -> msToken -> Gnarly."""
    base = urlencode(sorted(params.items()), quote_via=quote)
    signed = base
    if use_dynosaur:
        signed += "&" + urlencode([("X-Dynosaur", get_X_Dynosaur(base, ua, "", url=referer))], quote_via=quote)
    if ms_token:
        signed += "&" + urlencode([("msToken", ms_token)], quote_via=quote)
    gnarly = get_X_Gnarly(signed, user_agent=ua)
    return f"{endpoint}?{signed}&" + urlencode([("X-Bogus", STATIC_X_BOGUS), ("X-Gnarly", gnarly)], quote_via=quote)


def mint_ms_token(session, ua: str) -> str:
    """GET trang chủ không proxy, lấy msToken từ Set-Cookie (rỗng nếu không có)."""
    pause()
    try:
        resp = session.get(HOME_URL, headers={"user-agent": ua, "accept": "text/html,*/*;q=0.8"}, timeout=20)
        token = session.cookies.get("msToken") or resp.cookies.get("msToken") or ""
        print(
            f"    [mint msToken] http={resp.status_code} len={len(resp.content)} msToken={'có' if token else 'KHÔNG'}"
        )
        return token
    except Exception as exc:  # noqa: BLE001 - probe, chỉ in lỗi
        print(f"    [mint msToken] lỗi {type(exc).__name__}: {exc}")
        return ""


def call(session, url: str, ua: str, referer: str) -> dict:
    """Gửi một request, trả về bản tóm tắt để in bảng."""
    pause()
    headers = {
        "accept": "application/json, text/plain, */*",
        "accept-language": "en-US,en;q=0.9,vi;q=0.8",
        "referer": referer,
        "user-agent": ua,
    }
    started = time.time()
    out = {
        "http": "-",
        "code": "-",
        "n": 0,
        "has_more": "-",
        "total": "-",
        "first": "",
        "elapsed": 0.0,
        "cursor": None,
        "reply_id": "",
        "body": 0,
    }
    try:
        resp = session.get(url, headers=headers, timeout=30)
        out["http"] = resp.status_code
        out["body"] = len(resp.content)
        if resp.content:
            data = resp.json()
            out["code"] = data.get("status_code", "-")
            items = data.get("comments") or []
            out["n"] = len(items)
            out["has_more"] = data.get("has_more", "-")
            out["total"] = data.get("total", "-")
            out["cursor"] = data.get("cursor")
            if items:
                out["first"] = (items[0].get("text") or "").replace("\n", " ")[:40]
            for item in items:
                if (item.get("reply_comment_total") or 0) > 0:
                    out["reply_id"] = item.get("cid") or ""
                    break
    except Exception as exc:  # noqa: BLE001 - probe, chỉ in lỗi
        out["first"] = f"ERR {type(exc).__name__}: {str(exc)[:60]}"
    out["elapsed"] = time.time() - started
    return out


def run_variant(
    name: str, video_id: str, pages: int, builder, ua: str, impersonate: str, use_dynosaur: bool, mint: bool
) -> list[tuple[str, dict]]:
    """Chạy `variant`."""
    print(f"\n=== Biến thể {name} ===")
    session = cr.Session(impersonate=impersonate)
    ms_token = mint_ms_token(session, ua) if mint else fake_ms_token()
    referer = f"https://www.tiktok.com/@_/video/{video_id}"
    rows = []
    cursor = 0
    reply_id = ""
    for page in range(1, pages + 1):
        url = sign_url(COMMENT_ITEM_LIST_URL, builder(video_id, cursor), ua, ms_token, use_dynosaur, referer)
        res = call(session, url, ua, referer)
        rows.append((f"{name} trang{page}", res))
        print(f"    trang {page}: http={res['http']} code={res['code']} n={res['n']} body={res['body']}")
        if not reply_id:
            reply_id = res["reply_id"]
        if res["n"] == 0 or not res["has_more"] or res["cursor"] is None:
            break
        cursor = res["cursor"]
    if reply_id:
        url = sign_url(COMMENT_REPLY_LIST_URL, builder(video_id, 0, reply_id), ua, ms_token, use_dynosaur, referer)
        res = call(session, url, ua, referer)
        rows.append((f"{name} reply", res))
        print(f"    reply: http={res['http']} code={res['code']} n={res['n']} body={res['body']}")
    return rows


def main() -> None:
    """Chạy điểm vào của công cụ dòng lệnh."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--video-id", default=DEFAULT_VIDEO_ID)
    parser.add_argument("--pages", type=int, default=2)
    parser.add_argument("--count", type=int, default=20, help="số comment mỗi trang (nhỏ để thử phân trang)")
    args = parser.parse_args()
    global COUNT
    COUNT = str(args.count)

    rows: list[tuple[str, dict]] = []
    rows += run_variant("A", args.video_id, args.pages, android_params, ANDROID_UA, ANDROID_IMPERSONATE, True, False)
    rows += run_variant("B", args.video_id, args.pages, android_params, ANDROID_UA, ANDROID_IMPERSONATE, False, False)
    rows += run_variant("C", args.video_id, args.pages, android_params, ANDROID_UA, ANDROID_IMPERSONATE, True, True)
    rows += run_variant(
        "D", args.video_id, args.pages, web_params, CURL_CFFI_UA, CURL_CFFI_IMPERSONATE_TARGET, True, True
    )

    print("\n" + f"{'biến thể':<10} {'http':<5} {'code':<5} {'n':<4} {'more':<5} {'total':<7} {'giây':<6} comment đầu")
    for label, r in rows:
        print(
            f"{label:<10} {r['http']!s:<5} {r['code']!s:<5} {r['n']:<4} {r['has_more']!s:<5} {r['total']!s:<7} {r['elapsed']:<6.1f} {r['first']}"
        )


if __name__ == "__main__":
    main()
