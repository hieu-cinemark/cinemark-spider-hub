"""Probe MỘT LẦN (chẩn đoán, không chạy tự động): tài khoản TikTok đã đăng nhập có lấy được dữ liệu không.

Kiểm đúng ca đã báo hỏng 16/12/2026: tài khoản trong pool có `sessionid` thật, qua proxy 103.51.120.98, nhận
200 body rỗng ở `/api/challenge/item_list/` và `/api/search/general/full/` trong khi `/api/challenge/detail/`
cùng danh tính vẫn trả dữ liệu.

Vì sao tách khỏi spider: cần KẾT QUẢ TỪNG ENDPOINT của cùng một danh tính/IP, thứ spider không in ra (nó chỉ
báo lỗi chung). Mỗi tổ hợp (tài khoản x proxy) tốn 3 request, giãn cách `--gap` giây như client thật.

    python -m scripts.probe_tiktok_logged_in --email a@x.com --proxy 1.2.3.4:8080
    python -m scripts.probe_tiktok_logged_in --all

Chỉ đọc: không ghi D1/Kafka, không đổi trạng thái tài khoản. Chạy đúng `TikTokClient` của production (chữ ký,
f8, throttling, `user_is_login` y hệt lúc cào thật) và đi qua đúng đường proxy lease của production - để chọn
đúng một proxy, lease được ghim sẵn cho tài khoản đó trước khi tạo client.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Any

from social_crawler.clients.redis import RedisCache
from social_crawler.core.logger import get_logger
from social_crawler.db import d1
from social_crawler.spiders.common.session_state import cookie_map
from social_crawler.spiders.tiktok.auth.accounts import is_logged_in_cookie
from social_crawler.spiders.tiktok.client import TikTokBlockedError, TikTokClient

logger = get_logger(__name__)

PROBE_HASHTAG = "fyp"
DETAIL_URL = "https://www.tiktok.com/api/challenge/detail/"
ITEM_LIST_URL = "https://www.tiktok.com/api/challenge/item_list/"
SEARCH_URL = "https://www.tiktok.com/api/search/general/full/"


def _account(identifier: str) -> dict[str, Any] | None:
    """Dòng platform_accounts theo email hoặc account_id, KỂ CẢ dòng đang cooldown - probe là chẩn đoán nên
    không đi qua bộ lọc của pool (bộ lọc đó chính là thứ có thể đang che mất triệu chứng)."""
    from social_crawler.db.accounts import account_dict

    rows = d1.query(
        "SELECT account_id, email, password, totp_secret, cookie, token, email_password, updated_at, session_host "
        "FROM platform_accounts WHERE platform='tiktok' AND enabled=1 AND (account_id=? OR lower(email)=?) LIMIT 1",
        [identifier, identifier.lower()],
    )
    return account_dict(dict(rows[0])) if rows else None


def _proxies() -> list[dict[str, Any]]:
    return [
        dict(row)
        for row in d1.query(
            "SELECT id, proxy_url, username, password, pool_id FROM platform_proxies "
            "WHERE platform='tiktok' AND enabled=1 AND (cooldown_until IS NULL OR cooldown_until <= ?) ORDER BY id",
            [d1.iso()],
        )
    ]


def _bind_lease(account_key: str, proxy_url: str) -> None:
    """Ghim lease của `proxy_url` cho tài khoản này, để `acquire_proxy_for_account` giao đúng proxy đó.

    Đây là đúng cơ chế production dùng (runtime/proxy_lease.py): lease là một key Redis theo endpoint proxy,
    giữ tên chủ sở hữu. Ghi trước nghĩa là "tài khoản này đang giữ proxy này" - job thật cũng đọc đúng key đó.

    Args:
        account_key: Khoá nhận diện tài khoản.
        proxy_url: URL của proxy dùng cho kết nối.
    """
    from social_crawler.runtime import proxy_lease

    cache = RedisCache()
    cache.set(proxy_lease._lease_key(proxy_url), proxy_lease._owner(account_key), ttl_seconds=120)


def _release_lease(account_key: str, proxy_url: str) -> None:
    """Giải phóng `lease`.

    Args:
        account_key: Khoá nhận diện tài khoản.
        proxy_url: URL của proxy dùng cho kết nối.
    """
    from social_crawler.runtime import proxy_lease

    RedisCache().expire_if_equals(proxy_lease._lease_key(proxy_url), proxy_lease._owner(account_key), 1)


def _probe(identifier: str, proxy_url: str | None, gap: float, exclude: set[str]) -> dict[str, Any]:
    """3 request của cùng một danh tính trên cùng một proxy. `proxy_url` None = để pool tự chọn."""
    out: dict[str, Any] = {"account": identifier, "proxy": proxy_url or "(pool tự chọn)"}

    if proxy_url:
        account = _account(identifier)
        if account is None:
            return {**out, "error": "account_not_found"}
        _bind_lease(account["id"], proxy_url)

    # Ép ĐÚNG tài khoản: `next_account` xoay vòng nên phải loại mọi dòng khác, nếu không probe sẽ lặng lẽ
    # kiểm một tài khoản khác với tài khoản được hỏi (đã xảy ra ở lần chạy đầu).
    others = {
        str(row.get("account_id") or "")
        for row in d1.query("SELECT account_id FROM platform_accounts WHERE platform='tiktok' AND enabled=1")
    } - {str(_account(identifier).get("id")) if _account(identifier) else ""}
    try:
        client = TikTokClient(require_login=True, exclude_ids=others | exclude)
    except Exception as exc:  # noqa: BLE001 - probe: in lỗi ra là đủ
        return {**out, "error": f"{type(exc).__name__}: {exc}"[:200]}

    used_proxy = (client._proxy_cfg or {}).get("url") or "(IP máy)"
    cookies = cookie_map(account["cookie"]) if (account := _account(identifier)) else {}
    out.update(
        {
            "proxy": used_proxy,
            "device_id": client._device_id,
            "signed_as_login": client._is_logged_in,
            "logged_in_cookie": is_logged_in_cookie(account.get("cookie") if account else ""),
            "cookie_count": len(cookies),
            "has_ms_token": bool(cookies.get("msToken")),
        }
    )

    def call(name: str, url: str, params: dict[str, str], referer: str, count_key: str) -> dict[str, Any]:
        # count_block=False: body rỗng ở đây là KẾT QUẢ CẦN ĐO, không phải dấu hiệu danh tính hỏng. Thiếu
        # tham số này thì mỗi lần probe rỗng lại cộng vào chuỗi 3 lần và TỰ TẮT tài khoản thật trong D1 -
        # đã xảy ra 16/12/2026 với cả hai dòng được kiểm (phải bật lại bằng reactivate_account).
        try:
            data = client._request(url, params, referer=referer, count_block=False)
        except TikTokBlockedError as exc:
            return {"ok": False, "error": str(exc)[:160]}
        except Exception as exc:  # noqa: BLE001 - probe
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:160]}
        body = data.get(count_key) or []
        return {"ok": True, "status_code": data.get("status_code"), "count": len(body)}

    try:
        # 1) detail - endpoint đối chứng: chấp nhận chữ ký khách nên phải trả dữ liệu.
        try:
            detail = client._request(
                DETAIL_URL,
                {"challengeName": PROBE_HASHTAG},
                referer=f"https://www.tiktok.com/tag/{PROBE_HASHTAG}",
                count_block=False,
            )
            challenge_id = ((detail.get("challengeInfo") or {}).get("challenge") or {}).get("id")
            out["detail"] = {"ok": bool(challenge_id), "challenge_id": challenge_id}
        except TikTokBlockedError as exc:
            out["detail"] = {"ok": False, "error": str(exc)[:160]}
            challenge_id = None
        time.sleep(gap)

        # 2) item_list - endpoint đã báo 200 body rỗng.
        if challenge_id:
            out["item_list"] = call(
                "item_list",
                ITEM_LIST_URL,
                {"challengeID": str(challenge_id), "count": "15", "cursor": "0"},
                f"https://www.tiktok.com/tag/{PROBE_HASHTAG}",
                "itemList",
            )
        else:
            out["item_list"] = {"ok": False, "error": "skipped: no challenge_id"}
        time.sleep(gap)

        # 3) search/general/full - endpoint thứ hai đã báo 200 body rỗng.
        out["search"] = call(
            "search",
            SEARCH_URL,
            {
                "keyword": "phim",
                "count": "12",
                "cursor": "0",
                "offset": "0",
                "from_page": "search",
                "search_source": "normal_search",
                "is_non_personalized_search": "0",
                "device_type": "web_h265",
                "referer": "",
                "root_referer": "",
            },
            "https://www.tiktok.com/search?q=phim",
            "data",
        )
    finally:
        if proxy_url:
            _release_lease(client._device_id, proxy_url)

    return out


def main() -> None:
    """Điểm vào CLI: chọn tài khoản/proxy cần thử, chạy `_probe` cho từng tổ hợp rồi in JSON từng ca và một
    bảng tổng hợp (detail / item_list / search của mỗi tài khoản trên mỗi proxy)."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--email", action="append", help="Email hoặc account_id (lặp lại được).")
    parser.add_argument("--all", action="store_true", help="Mọi dòng tiktok đang bật.")
    parser.add_argument("--proxy", help="Chỉ thử đúng proxy này (proxy_url trong platform_proxies).")
    parser.add_argument("--gap", type=float, default=4.0, help="Giây giãn cách giữa các request.")
    args = parser.parse_args()

    if args.all:
        targets = [
            str(row["account_id"])
            for row in d1.query(
                "SELECT account_id FROM platform_accounts WHERE platform='tiktok' AND enabled=1 ORDER BY id LIMIT 4"
            )
        ]
    elif args.email:
        targets = list(args.email)
    else:
        parser.error("cần --email hoặc --all")

    proxies = _proxies()
    if args.proxy:
        proxies = [p for p in proxies if p["proxy_url"] == args.proxy]
        if not proxies:
            print(f"không thấy proxy {args.proxy} đang dùng được")
            sys.exit(1)
    proxy_urls: list[str | None] = [p["proxy_url"] for p in proxies] or [None]

    results = []
    for target in targets:
        for proxy_url in proxy_urls:
            # KHÔNG tích luỹ `exclude` giữa các lượt: mỗi tổ hợp phải kiểm ĐÚNG tài khoản được hỏi, nên
            # `_probe` tự loại mọi dòng khác. Tích luỹ ở đây sẽ loại luôn chính tài khoản đó ở tổ hợp sau.
            result = _probe(target, proxy_url, args.gap, set())
            results.append(result)
            print(json.dumps(result, ensure_ascii=False))

    print("\n=== TỔNG HỢP ===")
    print(f"{'tài khoản':30} {'proxy':22} {'login':6} {'detail':7} {'item_list':10} {'search':7}")
    for r in results:
        if r.get("error"):
            print(f"{str(r['account'])[:30]:30} {str(r.get('proxy'))[:22]:22} LỖI: {r['error']}")
            continue
        verdict = {key: ("OK" if r.get(key, {}).get("ok") else "RỖNG") for key in ("detail", "item_list", "search")}
        print(
            f"{str(r['account'])[:30]:30} {str(r['proxy'])[:22]:22} {r['signed_as_login']!s:6} "
            f"{verdict['detail']:7} {verdict['item_list']:10} {verdict['search']:7}"
        )


if __name__ == "__main__":
    main()
