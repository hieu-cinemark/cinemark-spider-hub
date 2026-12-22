# Vận hành tài khoản Facebook

Tài liệu cho người vận hành: một tài khoản Facebook đi từ lúc nhập vào tới lúc cào và gặp sự cố ra sao. Cập nhật
18/11/2026. Giá trị trong ngoặc là mặc định. Hạn mức, nhịp và giờ yên lặng sửa ở dashboard (Settings › Proxy); phần hạ tầng còn
lại (số làn, Kafka, Redis) nằm trong `/opt/spider-hub/.env`.

## 1. Nguyên tắc

1. **Proxy dân dụng Việt Nam tự đổi IP mỗi 60 giây** (chốt 18/11/2026; 13/11/2026 đã bỏ IP tĩnh vì vẫn bị ban). Không ghim
   tài khoản vào proxy: mỗi job lấy một proxy đang trống trong danh sách Facebook (mục 5). Không dùng IP datacenter - chưa có
   cách tự phân biệt, người vận hành phải tự kiểm tra.
2. **Bật account và bật lịch là được nhận việc.** Không cần số ngày nuôi, cờ chỉ nuôi hay khai báo client.
3. **Tải thấp và rải đều.** Có hạn mức request theo ngày và theo khung giờ, nghỉ giữa các job, không chạy trong giờ yên
   lặng của Meta.
4. **Không có tác vụ Facebook nào chạy ngoài consumer.** Mọi việc dùng tài khoản đều đi qua hàng đợi Kafka
   `crawl_requests`, do bộ lập lịch của cinemark-api xếp. Không có cron nào trên VPS mở Facebook
   (lượt làm mới token định kỳ đã bỏ từ 31/10/2026).

## 2. Thêm tài khoản mới

1. **Proxy trước.** Danh sách proxy nền tảng Facebook trên dashboard phải có ít nhất bằng số làn (`FACEBOOK_LANES`) cổng khác
   nhau - mỗi cổng chỉ phục vụ một tài khoản tại một thời điểm. Nhãn static/rotating chỉ để ghi chú, không còn chặn gì.
2. **Đăng nhập trên máy của người vận hành, không đăng nhập trên VPS.** Dùng Safari cửa sổ riêng tư hoặc một hồ sơ
   Chrome mới, mạng nhà, không VPN. Lướt 2-3 phút, xác nhận nếu Facebook hỏi.
3. **Lấy cookie và User-Agent.**
   - Cookie: extension Cookie-Editor → Export → Header String, hoặc chép header `Cookie` của một request facebook.com.
   - UA: `chrome://version`, hoặc header `User-Agent`.
   - Cookie cần có `c_user`, `xs`, `datr`. `sb` và `fr` không bắt buộc.
4. **Nhập vào dashboard.** Form thêm/sửa tài khoản có ô Cookie và ô User-Agent. Nhập hàng loạt dùng "Nhập tài
   khoản/proxy bằng AI" với định dạng đủ số cột, ví dụ `ID | Pass | 2FA | Cookie | Token | Mail | Pass Mail | BO_QUA |
   BO_QUA2 | Ten`. Cột lạ bị bỏ qua, nhưng dòng nào có nhiều trường hơn định dạng sẽ bị báo lỗi.
5. **Không ghim proxy** (ô chọn proxy trên dòng tài khoản đã bỏ 18/11/2026). Đăng nhập tay qua proxy của hệ thống:
   `python -m scripts.open_account_browser <id> --login` - script giữ chỗ một cổng trống cho tài khoản tới khi nhấn Ctrl+C.
6. **Không đăng xuất trên máy đã lấy cookie**, và không mở tài khoản đó trên máy mình song song với hệ thống.

Cookie bị từ chối ngay khi nhập nếu thiếu `c_user`/`xs`/`datr`, `c_user` không khớp tài khoản, thiếu UA, UA có build Chrome không tồn
tại, hoặc `xs` cũ hơn `FACEBOOK_COOKIE_MAX_AGE_DAYS` (180, chưa chứng minh là ngưỡng đúng). Không tốn request nào lên Facebook.

Cách UA Facebook được xử lý (xem [native session](facebook-native-session.md) và [HTTP fallback](facebook-sdk-fallback.md)):
- Giữ nguyên User-Agent gốc đã đi kèm phiên, không tự nâng phiên bản hoặc đổi hệ điều hành.
- Không đổi UA điện thoại/Safari thành Chrome để dùng lại cookie. Restore bằng browser cần runtime tương thích với phiên đã lưu.
- Thiếu UA gốc thì cần thiết lập metadata/phiên đúng nguồn trước khi chạy; không gán fingerprint ngẫu nhiên.
- HTTP fallback dùng cookie + UA gốc và giao thức SDK đã kiểm chứng, không cần mở browser để dựng query. Transport HTTP không được coi là có fingerprint giống browser.

Cookie dạng JSON xuất từ extension (EditThisCookie, Cookie-Editor) cũng nhập được. Thuộc tính cookie được dựng khớp
Set-Cookie thật của facebook.com: `datr/sb/fr/xs` là HttpOnly, SameSite=None.

## 3. Sẵn sàng crawl

Facebook không còn luồng nuôi phiên, bộ đếm ngày nuôi hay bước bàn giao client. Account đang bật được chọn khi tới lịch,
miễn là phiên và proxy hợp lệ. Cờ `nurture_only` và metadata client từ bản cũ không còn chặn Facebook.
Job nuôi Facebook còn tồn trong Kafka được bỏ qua, không mở trình duyệt.

## 4. Cào

**Công tắc** (cinemark-api): lịch cào Facebook (`crawl_schedules`) bật thì có:
- lượt bài mới theo giờ chạy của lịch;
- lượt đào bài cũ mỗi giờ;
- lượt cào bình luận (cần cả lịch bình luận Facebook);
- bài booking theo dõi.

Tắt lịch cào là ngừng xếp các lượt crawl theo lịch. Các lượt nền có tài khoản còn cần bật riêng `FACEBOOK_BACKGROUND_CRAWL_ENABLED`.

**Chọn từ khoá** (`app/services/crawl/crawl_lanes.py`):
- Phim ra rạp **tháng này hoặc tháng sau** được cào ở mọi lượt bài mới và xếp đầu hàng.
- Phim đang chiếu khác và phim sắp chiếu xa hơn chỉ cào ở lượt chẵn.
- Lượt đào xếp theo: tháng này/tháng sau → đang chiếu → sắp chiếu → phim cũ.

**Làn** (`social_crawler/runtime/lanes.py`):
- `FACEBOOK_LANES` (2) consumer song song, mỗi làn giữ cố định một tài khoản tới 05:30 sáng hôm sau.
- Hai làn không dùng chung tài khoản, không dùng chung proxy. Làn cũng không nhận tài khoản có cổng proxy vẫn đang bị tài
  khoản khác giữ: cổng được giữ thêm 15 phút sau request cuối.
- Làn không có tài khoản thì rút khỏi nhóm Kafka. Job bị giao lại do nhóm chia lại partition được nhận ra qua `run_id` và
  bỏ qua (`consumer/dispatch._already_done`).

**Hạn mức** (`social_crawler/runtime/search_budget.py`, cài ở dashboard, không phải `.env`):
- `fb_daily_request_cap` (400) request/tài khoản/ngày, chia `fb_fresh_share` (0.4) cho bài mới và phần còn lại
  cho đào bài cũ.
- Phần bài mới mở dần theo `fb_fresh_periods` (06, 09, 12, 15, 18, 21h), phần đào bài cũ mở dần mỗi giờ. Job bị bỏ
  qua với lý do "daily search cap reached" khi phần của khung giờ đã dùng hết. Đó là hành vi đúng.
- Tài khoản mới: 3 ngày cào đầu chỉ được 20%, 40%, 70% hạn mức (`fb_new_account_ramp`).
- Chạy lại sau khi nghỉ: tài khoản không crawl từ `fb_restart_idle_days` (3) ngày trở lên, hoặc chưa từng crawl, bắt đầu
  lại từ `fb_restart_daily_caps` (100, 150, 200, 300 request/ngày) rồi mới đủ hạn mức ngày. Tài khoản đang vừa là tài khoản
  mới vừa trong giai đoạn này dùng mức thấp hơn. Các số này là điểm xuất phát, chưa chứng minh là an toàn.
- Hết hạn mức ngày: tài khoản nghỉ tới `fb_cap_rest_until` (05:30).

**Nhịp** (dashboard › Settings › Proxy › "Nhịp job Facebook/Threads", từ 18/11/2026; trước đó là biến `.env`):
- Giờ yên lặng Meta `meta_quiet_hours` (23:30-05:30): không chạy job Facebook/Threads nào. Message Kafka nằm chờ, không mất:
  từ 18/11/2026 poll trong lúc dừng pause lại mọi partition mới nhận sau rebalance và seek về message lỡ đọc.
- Nghỉ `facebook_job_pause_min/max_seconds` (30-90 giây) giữa các job tìm kiếm, `facebook_comments_pause_*` (15-30) giữa job
  bình luận, `threads_job_pause_*` (10-30) cho Threads.
- Job tìm kiếm chờ quá `facebook_stale_job_hours` (6; làn bài mới 3, làn đào 2) thì bỏ, lượt sau xếp lại.

**Trang nguồn:** đọc không đăng nhập qua job `public_page` (proxy công khai); đường đọc bảng tin bằng tài khoản (`page_feed`) đã bỏ ngày 17/11/2026 và được khôi phục 22/12/2026, chỉ chạy trên Mac (mục "Khôi phục page_feed" cuối file).

## 5. Proxy và IP

- Mọi proxy là proxy xoay; loại đang dùng tự đổi IP mỗi 60 giây (18/11/2026). Không ghim tài khoản vào proxy (bỏ 13/11/2026; cột
  `platform_accounts.assigned_proxy_id` còn trong DB nhưng không code nào đọc).
- Mỗi job có tài khoản (cào, đăng nhập, nuôi) lấy proxy dùng lâu nhất chưa dùng lại trong danh sách của nền tảng
  (`runtime/proxy_lease.py`) và **giữ chỗ cổng (host:port) đó** cho tài khoản tới khi job xong. Giữ theo cổng, không theo id
  dòng: hai dòng trỏ cùng cổng không bao giờ được giao cho hai tài khoản cùng lúc (trước 18/11/2026 khoá theo id nên có thể).
- Không có proxy trống thì job chờ và được xếp lại, **không bao giờ chạy bằng IP của VPS**, không mượn proxy nền tảng khác.
- Vì IP đổi theo phút, các request của cùng một phiên đi qua nhiều IP. IP thoát lúc đăng nhập được ghi lại
  (`account_egress`) để đối chiếu khi có checkpoint, không chặn.
- Đọc số liệu bài không cần đăng nhập (`post_metrics`) chỉ dùng proxy không thuộc danh sách Facebook/Threads và không trỏ cùng
  cổng với proxy nào của hai nền tảng đó.
- Kiểm tra proxy định kỳ: cron `social_crawler.health.proxy_health_check` mỗi 5 phút.

## 6. Trình duyệt

- Mọi chỗ mở trình duyệt dùng `browser_interaction.launch_chromium()`: bản Chromium đầy đủ ở chế độ headless mới
  (`BROWSER_CHROMIUM_CHANNEL=chromium`). Headless shell mặc định của Playwright lộ 9 dấu bot.
- Máy chạy cần `python -m patchright install chromium`. Thiếu thì lùi về headless shell và ghi log
  `chromium_channel_launch_failed`.
- UA và Client Hints của trình duyệt khớp với dấu TLS của đường gửi lại request (`core/fingerprint.py`).

## 7. Sự cố và cách xử lý

| Log / dấu hiệu | Ý nghĩa | Hệ thống tự làm | Người vận hành |
|---|---|---|---|
| `account_warning_detected` | Meta hiện cảnh báo "hành vi tự động" / "tạm thời bị chặn" | Cho nghỉ `META_WARNING_REST_HOURS` (12) giờ, báo Telegram | Theo dõi. Lặp lại thì giảm tải |
| `nurture_checkpoint`, `account_disabled_checkpoint_suspected` | Checkpoint (xác minh danh tính, selfie, Google) | Tắt tài khoản | Selfie/giấy tờ/Google không có mail: xoá tài khoản. "Xác nhận đây là bạn": đăng nhập tay |
| `nurture_session_dead`, `logged_out_session_detected` | Phiên bị Facebook đăng xuất | Đánh dấu `dead`. Auto-login đang tắt nên không tự đăng nhập lại | Đăng nhập lại trên browser thật, dán cookie mới, gỡ `dead` |
| `facebook_consent_page_seen` / `facebook_stuck_on_consent_page` | Facebook đưa phiên sang trang đồng ý cookie toàn màn hình (hay gặp với phiên vừa nhập cookie) | Tự bấm "Cho phép tất cả cookie" rồi quay lại trang định mở; không qua được thì báo Telegram, **không** đánh dấu chết | Mở tay qua noVNC hoặc trên máy mình, bấm đồng ý |
| `proxy_port_busy_other_account` | Cổng đang bị tài khoản khác giữ | Bỏ lượt/thử lại sau | Không cần làm gì. Lặp nhiều thì tách proxy |
| `facebook_lane_session_refresh_failed` | Làn không dựng được phiên cho tài khoản | Cho tài khoản nghỉ 2 giờ | Xem log ngay trước đó |
| `crawl_job_skipped ... daily search cap reached` | Hết phần hạn mức của khung giờ | Bỏ job, lượt sau xếp lại | Không cần làm gì |
| `request_skipped_already_done` | Kafka giao lại job đã chạy xong | Bỏ qua | Không cần làm gì |

**Không có đăng nhập tự động.** Auto-login và nút "Đăng nhập tay" đã xoá ngày 04/11/2026 (đăng nhập mật khẩu qua trình duyệt tự động bị từ chối
từ tháng 9). Phiên chỉ đến từ cookie của trình duyệt thật. `bootstrap --manual` vẫn dùng được từ dòng lệnh.

**Một trình duyệt, một tài khoản.** Cookie `datr` là mã thiết bị. Đăng nhập nhiều tài khoản trên cùng một trình duyệt
(cùng Safari, cùng hồ sơ Chrome) thì Facebook thấy chúng dùng chung một thiết bị: một tài khoản bị checkpoint kéo theo
cả nhóm. Mỗi tài khoản dùng một cửa sổ riêng tư mới hoặc một hồ sơ Chrome riêng.

## 8. Cron trên VPS (user `app`)

```
*/5 * * * *  ... .venv/bin/python -m social_crawler.health.proxy_health_check
15 * * * *   (cinemark-api) scripts.visobert_label
```

Đã gỡ ngày 31/10/2026, **không thêm lại**:
- Lượt làm mới token định kỳ: mở Facebook bằng tài khoản bất kỳ mỗi 4 giờ, kể cả trong giờ yên lặng.
- `scripts/daily_run.sh`: đã xoá khỏi repo.
- Dò sức khoẻ Facebook/Threads bằng tìm kiếm mỗi 20 phút: đã xoá khỏi `social_crawler.health.health_check` ngày 04/11/2026.

## 9. Biến môi trường đáng chú ý

> Hạn mức request Facebook/Threads (tên khoá `fb_*`, `threads_hourly_request_cap`) không còn là biến `.env` từ 17/11/2026: sửa ở dashboard (Settings › Proxy › "Hạn mức request Facebook/Threads"), lưu ở `proxy_settings`, cinemark-api là nơi ghi mặc định.

| Biến | Mặc định | Ghi chú |
|---|---|---|
| `FACEBOOK_LANES` | 2 | Không lớn hơn số partition của `crawl_requests` |
| `TIKTOK_MAX_LANES` | 4 | Số lane TikTok tối đa, cố định lúc khởi động (tên cũ `TIKTOK_LANES` vẫn được nhận). Số job chạy song song thật lấy từ dashboard (`tiktok_lanes`, 0 = tự chia từ `lanes_total`), không vượt giá trị này và không vượt số cổng lease của nguồn (cổng đầu tiên dành cho phiên đã đăng nhập, lane không dùng); đổi trên dashboard có hiệu lực sau tối đa ~90 giây (30s đọc lại + 60s cache cài đặt); mỗi tiến trình chạy worker TikTok cần `CRAWLER_INSTANCE_ID` riêng; mỗi job giữ một cổng riêng của nguồn `tiktok_synthetic_provider`. Không lớn hơn số cổng chưa ghim của nguồn đó (số partition của `crawl_requests` không còn giới hạn: worker đọc hàng đợi Redis `crawl_tiktok:queue`) |
| `META_WARNING_REST_HOURS` | 12 | |
| `FACEBOOK_BROWSER_DIRECT` | tắt | 1 = bootstrap mở trình duyệt không proxy, chỉ để thử trên máy người vận hành |
| `FB_PAGE_FEED_TIME_FILTER` | 1 | 0 = lật bảng tin trang như cũ |
| `FACEBOOK_PAGE_FEED_LOCAL` | tắt | 1 = máy này được chạy job `page_feed`. `scripts/run_facebook_local.sh` đặt sẵn; VPS không đặt |
| `BROWSER_CHROMIUM_CHANNEL` | chromium | Rỗng = headless shell (lộ dấu bot) |

### Ghi chú deploy: lane TikTok động (thay đổi mặc định)

- Trước đây mặc định 1 lane TikTok (`TIKTOK_LANES=1`). Nay luôn tạo `TIKTOK_MAX_LANES` task (mặc định **4**) và số job chạy thật do dashboard quyết định (`tiktok_lanes`; 0 = tự chia từ `lanes_total`, mặc định 16 thì ra 4).
- Giới hạn tự bị chặn theo số cổng lease của nguồn `tiktok_synthetic_provider` (cổng đầu tiên dành cho phiên đã đăng nhập, lane không dùng). Nguồn ít cổng thì số job song song giảm theo, không cần chỉnh tay.
- Muốn giữ hành vi cũ: đặt `tiktok_lanes = 1` ở dashboard (không cần restart).
- Deploy cinemark-api trước (khoá `tiktok_lanes`), rồi restart spider-hub-crawl một lần. Nếu `.env` VPS còn `TIKTOK_LANES=1` thì max vẫn là 1: xoá hoặc đổi.
- Lane không xin được cổng thì job được xếp lại với backoff (không báo Telegram).

## Pool tài khoản + proxy (12/2026)

Mỗi tài khoản và mỗi proxy có cột `pool_id` (bảng `proxy_pools`, một pool thuộc đúng một nền tảng). Quy tắc:

- Tài khoản CHỈ dùng proxy cùng pool; không bao giờ mượn proxy của pool khác. Pool hết proxy rảnh thì job xếp lại (exit 75).
- Tài khoản không có pool thì KHÔNG chạy: không được chọn để crawl / đăng nhập / nuôi / bootstrap; chỉ định đích danh thì dừng với
  `AccountHasNoPoolError` (log `account_has_no_pool`, không xếp lại). Gán tài khoản vào pool trên dashboard để chạy lại.
- Luồng khách không dùng tài khoản (post_metrics, bình luận công khai, khám phá Facebook công khai, TikTok synthetic) không đổi.

Thứ tự triển khai (đúng thứ tự này, nếu không FB/Threads/TikTok dừng):

1. cinemark: áp migration config `0001_proxy_pools.sql` (thêm `pool_id`, bảng `proxy_pools`, seed pool "Mặc định"). Trên cinemark chạy
   `node scripts/db/mark-baseline-applied.mjs cinemark-config-db --apply` rồi
   `npx wrangler d1 migrations apply cinemark-config-db --remote` TRƯỚC khi deploy cinemark-api và spider-hub (theo thứ tự cinemark ->
   cinemark-api -> spider-hub).
2. cinemark-api: deploy (đọc/ghi `pool_id`, route `/settings/proxy-pools`).
3. spider-hub: deploy.

Migration tự seed mỗi nền tảng đang có tài khoản hoặc proxy một pool `pool_default_<platform>` tên "Mặc định" (trừ proxy `public`/`all`) và
gán mọi tài khoản + proxy hiện có vào đó, nên sau deploy mọi thứ chạy như cũ cho tới khi người vận hành chia lại pool.

## Chuyển phiên giữa Mac và VPS (13/12/2026)

Mỗi máy một Redis, nên một phiên chạy ở máy này rồi dựng lại ở máy kia từ cookie DB (cũ hơn cookie đã xoay) sẽ bị chuyển tới
`/hacked-protection/`. Quy tắc: **một phiên Facebook chỉ do một máy dùng.**

- Chủ sở hữu nằm ở cột `platform_accounts.session_host` trên D1 `cinemark-config-db` (dùng chung hai máy, nên hai máy không thể
  cùng nhận một tài khoản). Giá trị = tên máy (hostname, hoặc biến môi trường `FACEBOOK_SESSION_HOST` nếu đặt). Làn và
  `ensure_facebook_session` bỏ qua tài khoản thuộc máy khác (log `facebook_account_owned_by_other_host`, tối đa một lần mỗi giờ;
  tài khoản không bị đánh dấu chết); cột trống thì máy đầu tiên dùng nó nhận luôn (UPDATE nguyên tử). Kết quả kiểm tra được
  nhớ 60 giây trong Redis cục bộ. D1 không trả lời: chỉ chạy tiếp khi lần kiểm tra gần nhất cho biết chủ là máy này, ngược lại
  bỏ qua tài khoản.
- Cột chưa migrate: spider-hub log một lần `db_session_host_column_missing` rồi chạy như cũ (không khoá), nên deploy spider-hub
  trước migration không làm dừng cào.

### Triển khai lần đầu
1. Áp migration `0002_session_host.sql` cho `cinemark-config-db` (repo cinemark, `apps/api`).
2. Deploy spider-hub ở cả hai máy. **Đặt cố định `CRAWLER_INSTANCE_ID` và `FACEBOOK_SESSION_HOST` (mỗi máy một giá trị, vd. `mac` / `vps`)
   trong `.env`**: mặc định là hostname, mà macOS có thể đổi; hostname đổi thì danh sách job đang chạy theo instance
   (`crawl_priority:*:processing:<instance>`, `crawl_idle:*:processing:<instance>`) thành mồ côi và khoá chủ phiên lệch (máy không còn là
   chủ phiên của chính nó, không ghi được cookie về DB). Chưa đặt thì consumer cảnh báo Telegram lúc khởi động (`instance_env_not_configured`)
   và log `processing_lists_of_other_instances` nếu thấy danh sách còn mục của instance khác; trả tay bằng
   `python -m scripts.recover_processing <instance_id>` (mặc định dry-run, `--apply` để làm thật; chỉ khi instance đó không còn chạy).
   Danh sách processing chung cũ (không hậu tố) chỉ được trả khi đặt `RECOVER_LEGACY_PROCESSING=1` một lần trên một máy, lúc không còn bản cũ chạy.
   Chế độ dùng chung Redis qua tunnel: `handoff_session` từ chối (nguồn và đích là một Redis), chỉ đổi chủ bằng `--release`.
3. TRƯỚC khi bật lại cào, trên Mac chạy `.venv/bin/python -m scripts.handoff_session <tài khoản> --show-owner` cho từng tài khoản
   đang dùng. Cột trống nghĩa là máy nào dùng trước sẽ nhận - nếu cả hai máy đang chạy Facebook, hãy đặt chủ rõ ràng bằng
   handoff (dưới đây) hoặc dừng một máy.

### Chuyển phiên
Dừng việc đang chạy tài khoản đó ở máy nguồn (script từ chối khi còn khoá làn, lease, con trỏ active), rồi trên Mac (Redis VPS
qua tunnel `127.0.0.1:16379`):

```
.venv/bin/python -m scripts.handoff_session 63 --to-host <tên máy VPS> --to-redis-host 127.0.0.1 --to-redis-port 16379 --dry-run
.venv/bin/python -m scripts.handoff_session 63 --to-host <tên máy VPS> --to-redis-host 127.0.0.1 --to-redis-port 16379
.venv/bin/python -m scripts.handoff_session 63 --show-owner      # đọc session_host trên D1
.venv/bin/python -m scripts.handoff_session 63 --release         # xoá session_host để máy nào dùng trước nhận lại
```

Script chép storage_state, browser_identity, session_cache, comments_query, replies_query, http_operations (giữ TTL), xoá
`http_refresh_failed` / `protocol_pause` / `empty_node` / `cookie_db_sync` ở đích, ghi cookie mới nhất về D1 một lần, đặt
`session_host` = máy đích rồi xoá phiên ở nguồn (ghi D1 lỗi thì giữ nguyên phiên ở nguồn). Mật khẩu Redis đích:
`--to-redis-password` hoặc `HANDOFF_TO_REDIS_PASSWORD`. Chuyển ngược lại: chạy từ máy đang giữ phiên, đích là Redis của máy kia.

## Cào Facebook có tài khoản trên VPS (20/12/2026)

Cách đang chạy: consumer Facebook có tài khoản chạy trên VPS, **1 làn, 1 tài khoản**. Không bootstrap trên VPS: không mở
trình duyệt, không đăng nhập. Phiên được dựng bằng HTTP từ cookie trong D1 (`consumer/sessions.ensure_facebook_session`).
Dựng không được thì job bị bỏ qua, consumer không mở trình duyệt.

**Bật trên VPS** (`/opt/spider-hub/.env`, sao lưu trước khi sửa):
```
CRAWLER_PLATFORMS=facebook,facebook_public,threads,tiktok,youtube
FACEBOOK_LANES=1
```
rồi chạy `systemctl restart spider-hub-crawl`. Muốn tắt thì bỏ `facebook` khỏi `CRAWLER_PLATFORMS`. Giữ lại `facebook_public`:
đó là đường cào công khai (bình luận ẩn danh, trang nguồn) với topic và group riêng.

**Trước khi bật:**
1. Thử tài khoản bằng một GET trang chủ (không proxy, không ghi DB). Dùng được khi trả 200, `USER_ID` khớp `account_id` và có
   `fb_dtsg`. Bị chuyển tới `/checkpoint/...` thì phải xác minh tay trong trình duyệt hoặc xoá tài khoản, đừng để nó bật.
2. Chỉ bật đúng tài khoản sẽ dùng, tắt các tài khoản Facebook khác. Làn nhận bất kỳ tài khoản nào đang bật và dùng được.
3. Chuyển phiên sang VPS bằng `scripts.handoff_session` (mục trên), đích là `hostname` của VPS. Kiểm tra `.env` của VPS
   không đặt `FACEBOOK_SESSION_HOST` khác giá trị đó.
4. Bỏ job cũ: group `spider-hub.crawl-requests.facebook` phải ở trạng thái Empty, rồi đưa offset về cuối topic, ví dụ
   `kafka-consumer-groups.sh --group spider-hub.crawl-requests.facebook --topic crawl_requests --reset-offsets --to-latest --execute`.
   Không làm thì consumer chạy lại cả job đã cũ (job tìm kiếm quá hạn mới tự bị bỏ).

**Hạn mức an toàn đang dùng** (dashboard › Settings › Proxy; spider-hub đọc lại sau khoảng 60 giây):

| Khoá | Giá trị |
|---|---|
| `meta_quiet_hours` | 23:00-06:30 |
| `fb_daily_request_cap` / `fb_hourly_request_cap` | 150 / 25 |
| `fb_restart_daily_caps` | 60,100,150 (tài khoản nghỉ từ 3 ngày trở lên) |
| `fb_new_account_ramp` | 0.2,0.4,0.7 (tài khoản chưa cào lần nào) |
| `fb_run_max_requests` / `fb_run_rest_seconds` | 50 / 1200 |
| `facebook_job_pause_min/max_seconds` | 45 / 120 |
| `fb_cap_rest_until`, `fb_budget_periods` | 06:30 · 06:30,12:00,18:00 |
| Lịch cào `crawl_schedules` facebook | 09:30, 15:30, 20:30 |

Cờ `FACEBOOK_BACKGROUND_CRAWL_ENABLED` của cinemark-api để false, nên không có lượt đào bài cũ mỗi giờ.

**Kiểm tra sau khi bật** (Redis của VPS qua tunnel):
- Group Kafka ở trạng thái `Stable` với 1 thành viên.
- `facebook:lane:<máy>:0:account` = tài khoản đang dùng.
- Mỗi job có `fb_request_budget:<ngày>:<tài khoản>` và `facebook_request_hour:<giờ>:<tài khoản>` tăng dần.
- `account_events` có `session_reloaded_from_db` / `session_opened`, không có `checkpoint` hay `logged_out`.
- Lần thử đầu nên gửi một job nhỏ (`max_pages=2`, `recent_post=True`). Lần thử 20/12/2026 dùng 7 request qua proxy #55.

**Hiểu đúng dashboard:**
- "paused" trên dòng `crawl_requests · spider-hub.crawl-requests.facebook` nghĩa là group **không có consumer**. Đây không
  phải lỗi proxy.
- Topic `crawl_requests` dùng chung cho mọi nền tảng. Khi consumer Facebook tắt, số tồn của dòng này đếm cả job
  Threads/TikTok/YouTube đã chạy xong ở group khác, nên con số đó không phải số job Facebook đang chờ.
- Proxy thừa không giúp được gì khi thiếu tài khoản: mỗi tài khoản chỉ đi qua một proxy tại một thời điểm.

## Khôi phục page_feed (22/12/2026)

Job `page_feed` (cào bảng tin một Page bằng tài khoản, spider `facebook_page_feed`) được bật lại. Tham số: `page_url`, `page_id`,
`keyword_id`, `max_pages`, `since_days`, `dedupe`. Bài gửi lên `raw_posts` với `source="page"`, `source_page` như trước. Không còn
cào tab Reels.

**Chỉ chạy trên Mac.** cinemark-api gửi như mọi job qua topic `crawl_requests` (group `spider-hub.crawl-requests.facebook`). VPS cũng
có `facebook` trong `CRAWLER_PLATFORMS` nên có thể nhận message đó; máy không đặt `FACEBOOK_PAGE_FEED_LOCAL=1` không chạy mà chuyển
job sang Redis `crawl_local:facebook` rồi ack (Redis lỗi thì không ack, Kafka giao lại). Mac (`scripts/run_facebook_local.sh` đặt
`FACEBOOK_PAGE_FEED_LOCAL=1`) chạy thẳng job từ Kafka và xả `crawl_local:facebook` mỗi vòng, ngay sau làn ưu tiên; khởi động thì trả job
dở (`crawl_local:facebook:processing`) về hàng đợi. Mac tắt thì job nằm yên trong Redis tới khi Mac chạy lại (không mất, không hết hạn).
Không có công tắc `facebook_account_page_feed` ở proxy_settings nữa: muốn tắt thì đừng chạy script Mac (hoặc bỏ cờ).

**TODO - chưa thử với Facebook thật.** Ngày 13/11/2026 Facebook đổi biến của `ProfileCometTimelineFeedRefetchQuery` và bản cũ chết ở
request đầu. Công thức (doc_id + variables_template) KHÔNG nằm trong code mà ở Redis `facebook:page_feed_query:<tài khoản>`; thiếu thì
`sdk_fallback.ensure_recipe` dựng từ mẫu của thư viện `facebook_gql_scraper` (có thể đã cũ). Cách bắt lại và thử:
1. Xoá key `facebook:page_feed_query:<tài khoản>` trong Redis (`ensure_recipe` không dựng lại khi key còn), rồi dựng lại: `python -m social_crawler.spiders.facebook.auth.sdk_fallback --account <tài khoản> --feature page_feed`
   (không mở trình duyệt; chỉ tải bundle để lấy doc_id).
2. Nếu Facebook vẫn từ chối (log `graphql_error_unclassified` / `page_feed_time_filter_rejected` / lỗi `missing_required_variable_value`):
   mở một Page trong Chrome đã đăng nhập, DevTools > Network > lọc `graphql`, cuộn bảng tin tới khi thấy request
   `ProfileCometTimelineFeedRefetchQuery`, lấy `doc_id` và `variables`, rồi ghi vào Redis (qua tunnel của script Mac):
   `RedisCache().set("facebook:page_feed_query:<tài khoản>", {"doc_id": "...", "fb_api_req_friendly_name": "ProfileCometTimelineFeedRefetchQuery",
   "variables_template": {...variables...}}, ttl_seconds=...)`. Đặt `id` và `cursor` trong `variables_template` về `null`; code ghi đè
   `id`, `cursor`, `count`. Khi `variables` có thêm khoá `__relay_internal__pv__*` mới thì giữ nguyên, đó chính là phần Facebook đã đổi.
3. Thử nhỏ trước, một tài khoản, `max_pages=2`, `dedupe=false`: `scrapy crawl facebook_page_feed -a page_url="https://www.facebook.com/<trang>" -a max_pages=2 -a dry_run=true`
   (dry_run chỉ ghi log từng bài, không gửi Kafka) rồi mới gửi job thật `max_pages=2` qua `crawl_requests`. Mỗi lượt tốn vài request của tài khoản
   (xem hạn mức ở mục trên).
Chưa có công cụ bắt công thức tự động (bootstrap `--page-url` đã bỏ cùng ngày 17/11/2026); nếu bắt tay thấy phiền thì thêm lại là việc riêng.
