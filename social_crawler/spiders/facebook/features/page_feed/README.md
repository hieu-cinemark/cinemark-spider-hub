# social_crawler/spiders/facebook/features/page_feed

Cào bảng tin của trang nguồn bằng tài khoản, đọc mới nhất trước, dừng ở bài đã có. Job: `consumer/jobs/page_feed.py`. Chỉ chạy trên Mac (`FACEBOOK_PAGE_FEED_LOCAL=1`).

## Các file

| File | Việc nó làm |
|---|---|
| `page_feed.py` | Spider `facebook_page_feed`: bảng tin bài của một Page/Profile Facebook (fanpage phim, nhà phát hành, trang review). Khôi phục 22/12/2026, không còn tab Reels. |
