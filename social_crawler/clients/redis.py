from __future__ import annotations

import json
import os
import time
from typing import Any

import redis

from social_crawler.core.jsonutil import loads_or_none
from social_crawler.core.logger import get_logger

logger = get_logger(__name__)

_DELETE_IF_EQUALS_LUA = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0"
_EXPIRE_IF_EQUALS_LUA = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('EXPIRE', KEYS[1], ARGV[2]) end return 0"
)


class RedisCache:
    """Lớp bọc mỏng quanh redis-py: serialize giá trị thành JSON và thêm prefix cho mọi key để
    key của project này không đụng với key của project khác trên một instance Redis dùng
    chung."""

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        db: int | None = None,
        password: str | None = None,
        prefix: str = "social_crawler:",
    ):
        """Khởi tạo `RedisCache`."""
        self._prefix = prefix
        self._client = redis.Redis(
            host=host or os.environ.get("REDIS_HOST", "localhost"),
            port=port or int(os.environ.get("REDIS_PORT", "6379")),
            db=db if db is not None else int(os.environ.get("REDIS_DB", "0")),
            password=password or os.environ.get("REDIS_PASSWORD") or None,
            decode_responses=True,
        )

    def _key(self, key: str) -> str:
        return f"{self._prefix}{key}"

    def get(self, key: str) -> Any:
        raw = self._client.get(self._key(key))
        if raw is None:
            return None
        return json.loads(raw)

    def set(self, key: str, value: Any, ttl_seconds: int | None = None) -> None:
        """Thử lại vài lần khi Redis lỗi tạm thời trước khi bỏ cuộc - không có cái này, một lần
        trục trặc ngắn ngay sau một lần đăng nhập trình duyệt mới (có thể đã cần người giải
        captcha/2FA) sẽ crash với redis.RedisError không được xử lý và âm thầm vứt mất session
        đó, vì nó chỉ được lưu trong Redis, không bao giờ trên đĩa."""
        raw = json.dumps(value, ensure_ascii=False)
        last_exc: redis.RedisError | None = None
        for attempt in range(1, 4):
            try:
                self._client.set(self._key(key), raw, ex=ttl_seconds)
                return
            except redis.RedisError as exc:
                last_exc = exc
                logger.warning("redis_set_failed", key=key, attempt=attempt, error=exc)
                if attempt < 3:
                    time.sleep(0.5 * attempt)
        logger.error("redis_set_failed_permanently", key=key, error=last_exc)
        raise last_exc

    def _log_op_failed(self, op: str, key: str, exc: redis.RedisError) -> None:
        """Cảnh báo dùng chung cho mọi thao tác ghi bên dưới - khác với set() (có thử lại và đáng
        có event lỗi riêng), đây là các lần ghi bắn-rồi-quên đơn giản hơn, mà lỗ hổng chính là
        trước đây không có *bất kỳ* ngữ cảnh nào được log (op, key) trước khi redis.RedisError
        trần lan lên tới một chỗ except-rồi-chạy-tiếp chung chung nào đó cách vài tầng gọi."""
        logger.warning("redis_op_failed", op=op, key=key, error=exc)

    def set_many(self, entries: dict[str, tuple[Any, int | None]]) -> None:
        """Ghi snapshot phiên trong một lần; không để các recipe của nó lệch thế hệ cookie."""
        with self._client.pipeline(transaction=True) as pipe:
            for key, (value, ttl) in entries.items():
                pipe.set(self._key(key), json.dumps(value, ensure_ascii=False), ex=ttl)
            pipe.execute()

    def delete(self, key: str) -> None:
        """Xoá khoá khỏi bộ nhớ đệm Redis."""
        try:
            self._client.delete(self._key(key))
        except redis.RedisError as exc:
            self._log_op_failed("delete", key, exc)
            raise

    def lrem_by_id(self, key: str, run_id: str) -> None:
        """Bỏ một task JSON đang xếp hàng có id/run_id khớp."""
        full = self._key(key)
        try:
            raw_items = self._client.lrange(full, 0, -1) or []
        except redis.RedisError as exc:
            self._log_op_failed("lrem_by_id", key, exc)
            raise
        for raw in raw_items:
            item = loads_or_none(raw, source="redis_pending_queue")
            if item is None:
                continue
            if item.get("id") == run_id:
                try:
                    self._client.lrem(full, 1, raw)
                except redis.RedisError as exc:
                    self._log_op_failed("lrem_by_id", key, exc)
                    raise

    def lpush_capped(self, key: str, value: Any, cap: int) -> None:
        """Đẩy mục vào đầu danh sách Redis và giới hạn kích thước danh sách."""
        full = self._key(key)
        try:
            self._client.lpush(full, json.dumps(value, ensure_ascii=False))
            self._client.ltrim(full, 0, cap - 1)
        except redis.RedisError as exc:
            self._log_op_failed("lpush_capped", key, exc)
            raise

    def incr(self, key: str, amount: int = 1) -> int:
        """Tăng nguyên tử một bộ đếm số nguyên (ví dụ chỉ số xoay vòng) và trả về giá trị mới -
        khác với vòng get()-rồi-set(), cách này an toàn khi có nhiều chỗ gọi cùng lúc (ví dụ
        cron và lượt chạy tay chồng lên nhau) vì INCRBY của Redis là một thao tác nguyên tử duy
        nhất."""
        try:
            return self._client.incrby(self._key(key), amount)
        except redis.RedisError as exc:
            self._log_op_failed("incr", key, exc)
            raise

    def expire(self, key: str, ttl_seconds: int) -> None:
        """Đặt/làm mới TTL của một key mà không đụng tới giá trị - dùng sau incr() để bật cửa sổ
        trượt ở lần tăng đầu tiên của một bộ đếm mới, vì riêng incr() không bao giờ đặt hạn
        (một bộ đếm không ai đụng tới sẽ sống mãi)."""
        try:
            self._client.expire(self._key(key), ttl_seconds)
        except redis.RedisError as exc:
            self._log_op_failed("expire", key, exc)
            raise

    def exists(self, key: str) -> bool:
        return bool(self._client.exists(self._key(key)))

    def sadd(self, key: str, *members: str) -> int:
        """Thêm phần tử vào một set (ví dụ các id đã crawl) - trả về số phần tử mới được thêm."""
        if not members:
            return 0
        try:
            return self._client.sadd(self._key(key), *members)
        except redis.RedisError as exc:
            self._log_op_failed("sadd", key, exc)
            raise

    def srem(self, key: str, *members: str) -> int:
        """Bỏ phần tử khỏi một set - dùng để hoàn tác sadd() khi item chưa publish được."""
        if not members:
            return 0
        try:
            return self._client.srem(self._key(key), *members)
        except redis.RedisError as exc:
            self._log_op_failed("srem", key, exc)
            raise

    def claim_json(self, key: str, processing_key: str) -> tuple[str | None, Any]:
        """Hàng đợi tin cậy: chuyển phần tử cuối của `key` sang đầu `processing_key` (LMOVE, một bước nguyên tử) và trả về
        (chuỗi gốc, JSON đã parse). Xong việc thì ack() bằng chuỗi gốc; tiến trình chết giữa chừng thì phần tử vẫn nằm
        trong processing_key để requeue_processing() trả lại. (None, None) khi rỗng hoặc Redis lỗi."""
        try:
            raw = self._client.lmove(self._key(key), self._key(processing_key), "RIGHT", "LEFT")
        except redis.RedisError as exc:
            self._log_op_failed("lmove", key, exc)
            return None, None
        if raw is None:
            return None, None
        try:
            return raw, json.loads(raw)
        except ValueError:
            self.ack(processing_key, raw)  # rác không parse được: bỏ, đừng kẹt mãi trong processing
            return None, None

    def ack(self, processing_key: str, raw: str) -> None:
        try:
            self._client.lrem(self._key(processing_key), 1, raw)
        except redis.RedisError as exc:
            self._log_op_failed("lrem", processing_key, exc)

    def list_length(self, key: str) -> int:
        """Số phần tử của danh sách Redis `key`; Redis lỗi -> 0."""
        try:
            return int(self._client.llen(self._key(key)))
        except redis.RedisError as exc:
            self._log_op_failed("llen", key, exc)
            return 0

    def lrange_json(self, key: str) -> list[Any]:
        """Đọc một đoạn danh sách Redis và giải mã các mục JSON."""
        items = []
        for raw in self._client.lrange(self._key(key), 0, -1) or []:
            item = loads_or_none(raw, source="redis_list")
            if item is not None:
                items.append(item)
        return items

    def hincrby(self, key: str, field: str, amount: int = 1, ttl_seconds: int | None = None) -> None:
        """Bộ đếm theo dõi: Redis lỗi chỉ log, không làm hỏng việc đang đếm."""
        try:
            self._client.hincrby(self._key(key), field, amount)
            if ttl_seconds:
                self._client.expire(self._key(key), ttl_seconds)
        except redis.RedisError as exc:
            self._log_op_failed("hincrby", key, exc)

    def requeue_claim(self, processing_key: str, key: str, raw: str) -> bool:
        """Chỉ trả lại đúng mục đã nhận, nguyên tử và lặp lại được; worker khác giữ nguyên mục của mình."""
        script = """
        if redis.call('LREM', KEYS[1], 1, ARGV[1]) == 0 then return 0 end
        redis.call('LPUSH', KEYS[2], ARGV[1])
        return 1
        """
        return bool(self._client.eval(script, 2, self._key(processing_key), self._key(key), raw))

    def replace_claim(self, processing_key: str, key: str, raw: str, new_value: Any) -> bool:
        """Xếp lại một mục đã nhận dưới dạng MỚI (vd. tăng bộ đếm thử lại): gỡ `raw` khỏi processing_key và đẩy `new_value` vào CUỐI
        hàng `key` trong cùng một script Lua, nên crash giữa chừng không để mất job (cũng không có bản trùng). False khi `raw` không còn
        trong processing_key (đã được xử lý nơi khác) - khi đó không đẩy gì."""
        script = """
        if redis.call('LREM', KEYS[1], 1, ARGV[1]) == 0 then return 0 end
        redis.call('LPUSH', KEYS[2], ARGV[2])
        return 1
        """
        new_raw = json.dumps(new_value, ensure_ascii=False)
        return bool(self._client.eval(script, 2, self._key(processing_key), self._key(key), raw, new_raw))

    def requeue_processing(self, processing_key: str, key: str) -> int:
        """Trả mọi phần tử còn trong processing_key (job đang chạy dở lúc tiến trình trước dừng) về CUỐI hàng (phía RPOP
        lấy ra trước) của `key`. Số phần tử đã trả."""
        moved = 0
        try:
            while self._client.lmove(self._key(processing_key), self._key(key), "RIGHT", "RIGHT") is not None:
                moved += 1
        except redis.RedisError as exc:
            self._log_op_failed("lmove", processing_key, exc)
        return moved

    def next_counter(self, key: str, floor: int, ttl_seconds: int) -> int:
        """Cấp số thứ tự một cách nguyên tử. Lỗi Redis được ném lên, không bao giờ reset về giá trị gốc."""
        script = """
        local current = tonumber(redis.call('GET', KEYS[1]) or '0')
        local value = math.max(current, tonumber(ARGV[1])) + 1
        redis.call('SET', KEYS[1], tostring(value), 'EX', ARGV[2])
        return value
        """
        return int(self._client.eval(script, 1, self._key(key), floor, ttl_seconds))

    def set_nx(self, key: str, value: Any, ttl_seconds: int | None) -> bool:
        """Ghi key chỉ khi chưa tồn tại (SET NX EX) - khoá giữa các làn consumer. `ttl_seconds=None` = không hết hạn.
        Redis lỗi -> False."""
        try:
            return bool(
                self._client.set(self._key(key), json.dumps(value, ensure_ascii=False), nx=True, ex=ttl_seconds)
            )
        except redis.RedisError as exc:
            self._log_op_failed("set_nx", key, exc)
            return False

    def read_raw(self, key: str) -> tuple[str | None, int | None]:
        """Giá trị thô (chuỗi JSON, không giải mã) và TTL còn lại tính bằng mili giây của key; (None, None) khi key không có.
        TTL None = key không hết hạn. Dùng để chép nguyên một key sang Redis khác mà vẫn giữ hạn."""
        full = self._key(key)
        raw = self._client.get(full)
        if raw is None:
            return None, None
        ttl_ms = self._client.pttl(full)
        if ttl_ms is None or ttl_ms < 0:
            return raw, None
        return raw, int(ttl_ms)

    def write_raw(self, key: str, raw: str, ttl_ms: int | None) -> None:
        """Ghi giá trị thô (chuỗi JSON đã có sẵn) kèm TTL mili giây; ttl_ms None = không hết hạn. Cặp với read_raw."""
        self._client.set(self._key(key), raw, px=ttl_ms)

    def scan_keys(self, pattern: str) -> list[str]:
        """Key (đã bỏ prefix) khớp mẫu glob `pattern`, duyệt bằng SCAN (không chặn Redis). Redis lỗi -> []."""
        try:
            return [
                str(key)[len(self._prefix) :] for key in self._client.scan_iter(match=self._key(pattern), count=200)
            ]
        except redis.RedisError as exc:
            self._log_op_failed("scan_keys", pattern, exc)
            return []

    def delete_if_equals(self, key: str, value: Any) -> bool:
        """Xoá key chỉ khi giá trị đúng bằng `value` (nguyên tử bằng Lua) - nhả khoá theo chủ, không xoá nhầm khoá vừa
        sang tay người khác giữa lúc đọc và xoá. Redis lỗi -> False."""
        try:
            return bool(
                self._client.eval(_DELETE_IF_EQUALS_LUA, 1, self._key(key), json.dumps(value, ensure_ascii=False))
            )
        except redis.RedisError as exc:
            self._log_op_failed("delete_if_equals", key, exc)
            return False

    def expire_if_equals(self, key: str, value: Any, ttl_seconds: int) -> bool:
        """Gia hạn key chỉ khi giá trị đúng bằng `value` (nguyên tử). False = key không còn là của chỗ gọi. Redis lỗi thì
        raise: chỗ gọi cần phân biệt "mất quyền" với "chưa biết"."""
        return bool(
            self._client.eval(
                _EXPIRE_IF_EQUALS_LUA, 1, self._key(key), json.dumps(value, ensure_ascii=False), ttl_seconds
            )
        )

    def lpush_json(self, key: str, value: Any) -> None:
        """Tuần tự hoá dữ liệu sang JSON rồi đẩy vào đầu danh sách Redis."""
        try:
            self._client.lpush(self._key(key), json.dumps(value, ensure_ascii=False))
        except redis.RedisError as exc:
            self._log_op_failed("lpush", key, exc)
            raise

    def spop(self, key: str) -> str | None:
        """Lấy (và bỏ) một phần tử bất kỳ của set - hàng đợi handle của features/profiles của Threads."""
        try:
            return self._client.spop(self._key(key))
        except redis.RedisError as exc:
            self._log_op_failed("spop", key, exc)
            raise

    def hset_json(self, key: str, field: str, value: Any) -> None:
        """Ghi một trường của hash dưới dạng JSON (kết quả hồ sơ Threads cho cinemark-api gom)."""
        try:
            self._client.hset(self._key(key), field, json.dumps(value, ensure_ascii=False))
        except redis.RedisError as exc:
            self._log_op_failed("hset_json", key, exc)
            raise

    def sismember(self, key: str, member: str) -> bool:
        """Kiểm tra một giá trị có thuộc tập Redis hay không."""
        try:
            return bool(self._client.sismember(self._key(key), member))
        except redis.RedisError as exc:
            self._log_op_failed("sismember", key, exc)
            raise

    def add_if_new(self, key: str, ttl_seconds: int) -> bool:
        """Đánh dấu nguyên tử `key` là đã thấy trong ttl_seconds - True ở lần đầu (key chưa tồn
        tại), False nếu vẫn còn trong cửa sổ TTL của lần gọi trước. Cùng hợp đồng "cái này có
        mới không" như sadd(), nhưng TTL theo từng key thay vì một TTL của cả set phủ mọi phần
        tử như nhau - cho chỗ gọi coi *cùng* một id là mới lại sau khoảng ttl_seconds, thay vì
        nhớ nó mãi mãi (xem comment của SEEN_POSTS_TTL_SECONDS để biết vì sao nhớ vĩnh viễn là
        sai với nội dung có số liệu cứ thay đổi)."""
        try:
            return bool(self._client.set(self._key(key), "1", nx=True, ex=ttl_seconds))
        except redis.RedisError as exc:
            self._log_op_failed("add_if_new", key, exc)
            raise

    def ping(self) -> bool:
        """Kiểm tra kết nối đến Redis."""
        try:
            return bool(self._client.ping())
        except redis.RedisError as exc:
            logger.error("redis_connection_failed", error=exc)
            return False


def enable_dedupe_cache(spider_logger: Any) -> RedisCache | None:
    """Dùng chung cho start() của mọi spider: thử kết nối Redis và trả về một RedisCache để
    khử trùng nếu kết nối được, hoặc None để âm thầm quay về chỉ khử trùng trong lượt chạy -
    chỗ gọi chỉ việc `self._cache = enable_dedupe_cache(logger)` khi tham số `dedupe` của
    chúng được bật."""
    cache = RedisCache()
    if cache.ping():
        spider_logger.info("cross_run_dedupe_enabled")
        return cache
    spider_logger.warning("cross_run_dedupe_disabled", reason="redis_not_reachable")
    return None
