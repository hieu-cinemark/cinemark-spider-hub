# social_crawler/spiders/tiktok/signature

Tính chữ ký ở local. Hai bộ ký dùng chung `cipher.py`, `common.py`. SAI MỘT BIT là TikTok trả 200 body rỗng - sửa xong phải so với bản cũ bằng đầu vào cố định: `tests/test_tiktok_signature_golden.py` giữ token vàng sinh từ bản trước khi gộp (16/12/2026); đỏ ở đó nghĩa là thuật toán đã đổi.

## Các file

| File | Việc nó làm |
|---|---|
| `cipher.py` | Bộ mã hoá dùng chung của hai bộ ký TikTok (gnarly.py = X-Gnarly, dynosaur.py = X-Dynosaur). |
| `common.py` | Phần dùng chung của hai bộ ký: base64 hoán vị (`b64_custom`), `js_utf8`, bộ sinh số ngẫu nhiên (`SignerRandom`), `f8` (`fresh_f8` cho từng danh tính, `session_value` mặc định của tiến trình) và `calc_insert_pos`. |
| `dynosaur.py` | Tính tham số X-Dynosaur (băm biến thể FNV của chuỗi truy vấn kèm đường dẫn referer, mã hoá bằng `cipher.ChachaCipher`). |
| `gnarly.py` | Tính header X-Gnarly (md5 trên chuỗi truy vấn + X-Dynosaur + msToken, mã hoá bằng `cipher.ChachaCipher`). |

## `f8` (dấu vân tay thiết bị)

`f8` có mặt trong payload của **cả hai** chữ ký, nên nó phải đi theo danh tính:

- `TikTokClient` gọi `common.fresh_f8()` **một lần** trong `__init__` và truyền cùng `f8=self._f8` cho cả X-Dynosaur lẫn X-Gnarly của mọi request (xem `client.py`). Một client (một danh tính) giữ một giá trị suốt phiên; hai danh tính khác nhau có hai giá trị khác nhau.
- Gọi signer trực tiếp mà không truyền `f8` (script chẩn đoán) thì rơi về `common.session_value()` - một giá trị ổn định trong tiến trình, dùng chung cho cả hai bộ ký.

Trước 16/12/2026 mỗi module tự cache một `f8` riêng ở cấp module, nên trong **cùng một request** X-Dynosaur và X-Gnarly khai hai dấu vân tay thiết bị khác nhau - và cả hai lại cố định suốt đời process.

## Không truyền msToken / X-Dynosaur vào signer

`get_x_gnarly(query, user_agent=..., body=..., f8=..., **kwargs)` và `get_x_dynosaur(query, user_agent, body, **kwargs)` nhận đúng chuỗi `query` mà chỗ gọi đã ghép sẵn (thứ tự của `TikTokClient._request_once`: base -> `&X-Dynosaur=...` -> `&msToken=...`). X-Dynosaur và msToken **không** còn là tham số của signer (trước đây có nhưng bị bỏ qua); truyền chúng vào là `TypeError` để lỗi gọi sai lộ ra ngay.
