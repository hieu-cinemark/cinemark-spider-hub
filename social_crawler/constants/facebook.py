from __future__ import annotations

import os
from enum import StrEnum

GRAPHQL_URL = "https://www.facebook.com/api/graphql/"


class FacebookEntityType(StrEnum):
    """Các giá trị `__typename` GraphQL của Facebook mà project này rẽ nhánh trực tiếp. Không
    đầy đủ - chỉ những cái có xử lý riêng ở đâu đó trong extract.py."""

    STORY = "Story"
    FEEDBACK = "Feedback"
    PHOTO = "Photo"
    VIDEO = "Video"
    HASHTAG = "Hashtag"


# Node id của loại reaction trên Facebook là một id số cố định, giống nhau trên mọi tài
# khoản/ngôn ngữ - khác với top_reactions[].node.localized_name, vốn trả về theo ngôn ngữ
# mà cookie `locale` của tài khoản đang đặt (đã xác nhận: một tài khoản locale=vi_VN nhận
# "Thích" thay vì "Like"). Đặt key theo id đó để extract.py báo một tên tiếng Anh nhất quán
# bất kể tài khoản nào crawl bài. Giá trị đã xác nhận với một response thật cho "Like"
# (1635855486666999) - phần còn lại là các loại reaction chuẩn lâu đời khác của Facebook,
# cùng id được dùng từ khi Reactions ra mắt.
REACTION_ID_TO_NAME = {
    "1635855486666999": "like",
    "1678524932434102": "love",
    "115940658764963": "haha",
    "478547315650144": "wow",
    "908563459236466": "sad",
    "444813342392137": "angry",
    "613557422527858": "care",
}

# Key Redis
# Mọi key theo phiên đăng nhập đều được tạo theo mẫu cho từng tài khoản (`{account}` =
# email đăng nhập của tài khoản, đã chuẩn hoá - xem bootstrap._account_key - hoặc
# DEFAULT_ACCOUNT_KEY cho các luồng đăng nhập tay / import cookie hoàn toàn không đi qua
# FACEBOOK_ACCOUNTS). Không có cái này, mọi tài khoản sẽ ghi đè cùng một cache
# storage_state/token toàn cục, làm việc xoay vòng tài khoản trở nên vô nghĩa - mỗi tài
# khoản cần session riêng để được dùng lại độc lập ở lượt chạy sau thay vì đè lên của tài
# khoản trước.
DEFAULT_ACCOUNT_KEY = "default"
CACHE_REDIS_KEY_TMPL = "facebook:session_cache:{account}"
STATE_REDIS_KEY_TMPL = "facebook:storage_state:{account}"
COMMENTS_REDIS_KEY_TMPL = "facebook:comments_query:{account}"
# Cache tách riêng khỏi COMMENTS_REDIS_KEY_TMPL: trả lời một comment được định địa chỉ
# khác với danh sách comment cấp một của bài (xem FacebookGraphQLClient._reply_target_id)
# và có doc_id/variables_template bắt được riêng - xem `--type replies` của bootstrap.py.
REPLIES_REDIS_KEY_TMPL = "facebook:replies_query:{account}"
# Bảng tin của một Page/Profile (cào theo nguồn, khôi phục 22/12/2026) - công thức (doc_id + variables_template) cho
# ProfileCometTimelineFeedRefetchQuery. Dựng bằng `python -m ...auth.sdk_fallback --feature page_feed` hoặc ghi tay từ request
# bắt được trong trình duyệt (xem docs/facebook-accounts.md, mục "Khôi phục page_feed").
PAGE_FEED_REDIS_KEY_TMPL = "facebook:page_feed_query:{account}"
# Cache của tài khoản nào được FacebookGraphQLClient dùng khi không được chỉ định rõ - do
# bootstrap.py đặt sau mỗi lần chạy, để `scrapy crawl ...` lấy tài khoản nào vừa được
# bootstrap (lại) gần nhất.
ACTIVE_ACCOUNT_REDIS_KEY = "facebook:active_account"
# Chỉ số trong accounts.FACEBOOK_ACCOUNTS của tài khoản kế tiếp sẽ dùng để đăng nhập -
# được lưu lại để các lần bootstrap liên tiếp (ví dụ cron, cách nhau vài giờ/ngày) xoay
# vòng qua mọi tài khoản thay vì luôn dùng lại tài khoản đầu tiên.
ACCOUNT_ROTATION_REDIS_KEY = "facebook:account_rotation_index"

# Set toàn cục (không theo query): cùng một id bài/thực thể là cùng một đối tượng
# Facebook thật bất kể query tìm kiếm nào đưa nó ra, nên khử trùng áp dụng cả giữa các
# query, không chỉ giữa các lần chạy lặp lại của cùng một query.
SEEN_POSTS_KEY = "facebook:seen_post_ids"
SEEN_ENTITIES_KEY = "facebook:seen_entity_ids"
SEEN_COMMENTS_KEY = "facebook:seen_comment_ids"
# SEEN_POSTS_KEY dùng RedisCache.add_if_new (key TTL theo từng id), không dùng sadd - nhớ
# vĩnh viễn là sai với bài có comments_count/reactions_count/shares_count cứ thay đổi sau
# lần crawl đầu, cùng lý do như SEEN_POSTS_TTL_SECONDS của TikTok (constants/tiktok.py).
# Entity/comment cố ý giữ sadd() vĩnh viễn kiểu cũ - một entity (tham chiếu
# Hashtag/Photo/Video) không có số liệu riêng nào để bị cũ, và comment cũng chưa bao giờ
# được chuyển đổi cho TikTok (xem comments.py của spider đó), nên đây chỉ khớp một quyết
# định đã có, không phải quyết định mới.
SEEN_POSTS_TTL_SECONDS = 7 * 24 * 3600
# Cùng kiểu thoát sớm như hashtag_search của TikTok: dừng một từ khoá khi có chừng này
# trang GraphQL liên tiếp không ra bài *mới* nào (tất cả đã thấy rồi).
# 28/10/2026 (người vận hành chọn): đây là mốc DUY NHẤT - chuỗi tính cho cả từ khoá qua mọi khoảng ngày và tab Video,
# trang toàn bài đã thấy cũng tính (trước đó có thêm các mốc riêng 10/4/3 trang cho trang toàn bài đã thấy - đã bỏ).
# 20 -> 10 (28/10/2026, người vận hành chọn; cùng lúc mọi job tới 100 trang - không còn giới hạn 2 trang của lượt bài mới).
MAX_CONSECUTIVE_EMPTY_NEW_PAGES = int(os.getenv("FACEBOOK_NO_NEW_PAGES", "10"))
# Lượt quét theo khoảng ngày: chừng này ngày gần nhất mỗi ngày một khoảng riêng (mỗi khoảng là một tập kết quả riêng của
# Facebook - từ khoá đông bài chạm trần kết quả nếu gộp nhiều ngày), phần cũ hơn vẫn gộp theo auto_window_days.
SWEEP_DAILY_RECENT_DAYS = 7

# Cache token
# fb_dtsg/lsd/__rev thường còn hiệu lực vài giờ - quá mốc này thì bootstrap lại
CACHE_MAX_AGE_SECONDS = 6 * 3600

# Thử lại/backoff (graphql_client.py)
# Thử lại các lỗi tạm thời (bị giới hạn rate, 5xx, mạng chập chờn) với backoff.
# 401/403 KHÔNG thử lại - đó là token đã chết, không phải quá tải.
# 3 -> 5 (17/10/2026): proxy xoay qua đường mạng nhà dân hay rớt cả phút (Viettel "adslfail", CONNECT 500), 3 lần
# cách 2s/4s hỏng hết và bỏ cả từ khoá; 5 lần giãn 2/4/8/16s, kèm reset IP cổng proxy từ lần lỗi mạng thứ 2.
MAX_RETRIES = 5
RETRY_BACKOFF_BASE_SECONDS = 2.0
# Cộng thêm vào độ trễ cơ sở tăng theo cấp số để các lần thử lại không rơi đúng
# 2s/4s/8s mỗi lần - cùng lý do "khoảng cách đều tăm tắp tự nó đã là dấu hiệu của bot"
# như jitter giãn cách request bên dưới, chỉ là áp cho backoff thay vì nhịp thường.
RETRY_BACKOFF_JITTER_SECONDS = 1.0

# Giãn cách request (graphql_client.py)
# Mọi spider ở đây gọi thẳng curl_cffi thay vì đi qua downloader của Scrapy, nên
# DOWNLOAD_DELAY/AUTOTHROTTLE của Scrapy không bao giờ áp dụng - không có phần này, các
# trang/query liên tiếp sẽ bắn đi không có khoảng nghỉ nào. Jitter tránh khoảng cách đều
# tăm tắp, thứ tự nó đã là dấu hiệu của bot.
# 1.5-2.5s -> 5-10s (24/10/2026, sau đợt checkpoint): nhịp dày đều tăm tắp hàng trăm trang mỗi job là dấu hiệu bot.
# 5-10s -> 8-15s + "dừng đọc" (27/10/2026, Facebook gắt hơn): thỉnh thoảng (LONG_PAUSE_CHANCE) nghỉ thêm
# LONG_PAUSE_MIN-MAX giây như người dừng đọc một bài - khoảng đều trong một dải hẹp vẫn là một nhịp nhận ra được. Số bài
# gần như không đổi: hạn mức request/ngày (services/search_budget.py) mới là giới hạn, chậm hơn chỉ rải đều trong ngày.
# 28/10/2026: nới lại một chút để nhanh hơn (người vận hành chọn; nghỉ giữa các job 30-90s giữ nguyên): 5-10s, 5% nghỉ
# thêm 15-40s.
MIN_REQUEST_INTERVAL_SECONDS = float(os.getenv("FACEBOOK_MIN_REQUEST_INTERVAL", "5"))
REQUEST_INTERVAL_JITTER_SECONDS = float(os.getenv("FACEBOOK_REQUEST_JITTER", "5"))
LONG_PAUSE_CHANCE = float(os.getenv("FACEBOOK_LONG_PAUSE_CHANCE", "0.05"))
LONG_PAUSE_MIN_SECONDS = float(os.getenv("FACEBOOK_LONG_PAUSE_MIN", "15"))
LONG_PAUSE_MAX_SECONDS = float(os.getenv("FACEBOOK_LONG_PAUSE_MAX", "40"))
# Mức sàn lưu trong Redis nằm trên MIN_REQUEST_INTERVAL_SECONDS, tăng lên khi
# _post_with_retry gặp 429/5xx/mạng căng thẳng và giảm dần lại khi response sạch (xem
# CometGraphQLClient._adjust_interval) - một khoảng cách cố định không chậm lại khi lượt
# chạy bắt đầu bị bóp, nó chỉ cứ thử lại cùng nhịp cho tới khi MAX_RETRIES bỏ cuộc.
THROTTLE_REDIS_KEY_TMPL = "facebook:adaptive_interval:{account}"
ADAPTIVE_INTERVAL_MAX_SECONDS = 12.0

# Các trường request bắt được (bootstrap.py)
# Các trường trong body form-urlencoded đáng giữ để phát lại request GraphQL qua HTTP
# thường. __dyn/__csr/__hsdp/__hblp/__sjsp cố ý bỏ qua: chúng là bytecode mô tả module JS
# nào đã được nạp, chỉ dùng cho việc chia nhỏ code phía client - server vẫn trả lời bình
# thường khi thiếu chúng (đã thử với query tìm kiếm).
STATIC_BODY_FIELDS = (
    "av",
    "__user",
    "__a",
    "__req",
    "__hs",
    "dpr",
    "__ccg",
    "__rev",
    "__s",
    "__hsi",
    "__comet_req",
    "fb_dtsg",
    "jazoest",
    "lsd",
    "__spin_r",
    "__spin_b",
    "__spin_t",
    "__crn",
    "fb_api_caller_class",
)

STATIC_HEADER_FIELDS = (
    "user-agent",
    "sec-ch-ua",
    "sec-ch-ua-mobile",
    "sec-ch-ua-platform",
    "sec-ch-ua-platform-version",
    "sec-ch-ua-full-version-list",
    "x-asbd-id",
    # accept-language: browser của project này luôn chạy locale vi-VN (xem
    # browser_interaction.new_context) nhưng curl_cffi mặc định gửi "en-US,en;q=0.9" và
    # không có cách nào ghi đè nếu không nằm trong danh sách này. Thiếu nó thì cùng một
    # phiên gửi hai locale khác nhau: đường trình duyệt vi-VN, đường replay en-US.
    "accept-language",
)

# Text giao diện sắp xếp comment của comments_trigger - mọi context project này tạo đều
# có locale="vi-VN" (xem browser_interaction.new_context), nên Facebook hiển thị bằng
# tiếng Việt, không phải tiếng Anh. Tiếng Anh được giữ đầu/kèm theo cho tài khoản nào có
# cookie locale riêng ghi đè thành ngôn ngữ khác (xem ghi chú của REACTION_ID_TO_NAME về
# chuỗi phụ thuộc ngôn ngữ ở trên).
COMMENT_SORT_TRIGGER_TEXTS = ("Most relevant", "Phù hợp nhất")
COMMENT_SORT_NEWEST_TEXTS = ("Newest", "Mới nhất")
COMMENT_REPLY_TEXTS = ("Reply", "Phản hồi")
# Link mở rộng "N replies"/"Xem N câu trả lời" dưới một comment thực sự có reply - cố ý
# KHÔNG dùng lại COMMENT_REPLY_TEXTS ở trên, vốn là nút "Reply"/"Phản hồi" trơn để VIẾT
# reply mới (bấm vào đó mở ô soạn thảo, không phải lấy GraphQL - nhầm hai cái này sẽ làm
# replies_trigger bấm sai phần tử). Trong cách Facebook hiển thị nó luôn đi kèm một con
# số, mà mẫu này đòi có để phân biệt hai cái; khớp bằng regex (không phải text chính xác)
# vì từ ngữ/tiền tố chính xác ("Xem ", "View ") thay đổi và chưa được xác nhận cho mọi
# ngôn ngữ/bản deploy.
COMMENT_VIEW_REPLIES_PATTERN = r"\d+\s*(phản hồi|câu trả lời|repl(y|ies))"
# URL /videos/ dẫn tới trình phát Video Home riêng của Facebook (sidebar + trình phát +
# thanh Like/Comment/Share bên dưới) thay vì permalink bài thường - danh sách comment/nút
# sắp xếp hoàn toàn chưa có trong DOM cho tới khi bấm mở cái này (đã xác nhận với ảnh
# chụp màn hình thật: không có panel comment nào, chỉ có thanh đó). Thử trên bài
# permalink cũng vô hại, ở đó comment đã mở sẵn và đơn giản là không tìm thấy gì khớp
# (click_first chấp nhận chuyện đó - xem comments_trigger).
COMMENT_OPEN_BUTTON_TEXTS = ("Comment", "Bình luận")

# Ô tìm kiếm trên thanh trên cùng (27/10/2026: bootstrap / nuôi tài khoản gõ từ khoá vào đây thay vì mở thẳng URL kết
# quả - phiên vừa nạp cookie mà việc đầu tiên là mở /search/posts/?q=... dính checkpoint ngay). Không dùng text/aria-label
# vì giao diện theo ngôn ngữ của tài khoản (đã gặp tài khoản để tiếng Hindi).
SEARCH_BOX_SELECTORS = (
    'input[type="search"]',
    'input[role="combobox"][aria-autocomplete="list"]',
)

# Trên một browser context hoàn toàn mới (chưa có storage_state, nên chưa lưu đồng ý nào
# trước đó), Facebook hiện modal đồng ý cookie *đè lên* form đăng nhập trước mọi thứ khác
# - phải đóng nó trước, nếu không các ô email/mật khẩu bên dưới không chạm tới được dù
# chúng có trong DOM. Nút nào cũng được (cả hai đều chỉ đóng modal); chọn "Allow" trước vì
# "Decline" đôi khi kích hoạt thêm một bước xác nhận.
COOKIE_CONSENT_BUTTON_SELECTORS = (
    'button:has-text("Allow all cookies")',
    'button:has-text("Cho phép tất cả cookie")',
    'button:has-text("Decline optional cookies")',
    'button:has-text("Từ chối cookie không bắt buộc")',
)

# Body/header đầy đủ cho request GraphQL qua HTTP recipe (cờ FACEBOOK_FULL_BODY, dựng theo request fetch của Chrome thật).
# Các trường chỉ có khi cờ bật: extract_tokens vẫn lấy từ HTML, nhưng cờ tắt thì không lưu vào body_static và không gửi đi.
FULL_BODY_ONLY_FIELDS = ("__hs", "__spin_r", "__spin_b", "__spin_t", "dpr", "__ccg")
# Thứ tự trường body của Chrome thật (dict giữ thứ tự chèn); trường nào không có nguồn thì bỏ, không bịa.
# __dyn/__csr/__hsdp/__hblp/__sjsp cố ý không có trong danh sách này.
FULL_BODY_FIELD_ORDER = (
    "av",
    "__aaid",
    "__user",
    "__a",
    "__req",
    "__hs",
    "dpr",
    "__ccg",
    "__rev",
    "__s",
    "__hsi",
    "__comet_req",
    "fb_dtsg",
    "jazoest",
    "lsd",
    "__spin_r",
    "__spin_b",
    "__spin_t",
    "__crn",
)
# Build Chrome for Testing đang ghim (scripts/open_account_browser.py) cho sec-ch-ua-full-version-list của target
# chrome152_macos; thứ tự brand giống LOGIN_BROWSER_SEC_CH_UA (brand GREASE rồi Chromium, major.0.0.0 cho brand GREASE).
FULL_BODY_FULL_VERSION_LIST = {
    "chrome152_macos": '"Not?A_Brand";v="24.0.0.0", "Chromium";v="152.0.7977.82"',
}
# sec-ch-ua-platform-version cho macOS (giá trị ước lượng, chưa đo trên máy thật).
FULL_BODY_PLATFORM_VERSION_MACOS = '"26.6.2"'
# Header riêng của fetch GraphQL; "priority" ghi đè giá trị kiểu điều hướng "u=0, i" mặc định của curl_cffi.
FULL_BODY_FETCH_HEADERS = {
    "priority": "u=1, i",
    "sec-ch-ua-model": '""',
    "x-asbd-id": "359341",
}
FULL_BODY_ACCEPT_LANGUAGE_VI = "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7"
FULL_BODY_ACCEPT_LANGUAGE_EN = "en-US,en;q=0.9"
