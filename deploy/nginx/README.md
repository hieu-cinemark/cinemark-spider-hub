# deploy/nginx

Cấu hình nginx cho VPS: phục vụ spider-hub-dashboard (cổng 3001) và cinemark-api (`/api` -> cổng 8000) qua HTTPS, có WebSocket upgrade. Màn hình đăng nhập từ xa (Xvfb, x11vnc, noVNC) đã bỏ từ 04/11/2026 nên thư mục này chỉ còn nginx (trước đây tên `login-display`).

## Các file

| File | Việc nó làm |
|---|---|
| `install.sh` | Cài nginx, chứng chỉ tự ký và site `https://<IP VPS>:8443` (khi chưa có domain). |
| `install-domain.sh` | Cài site cho domain đã có chứng chỉ certbot (thay site IP:8443). |
| `nginx-spider-hub.conf` | Site IP:8443. |
| `nginx-spider-hub-domain.conf` | Site theo domain (`__DOMAIN__` được thay lúc cài). |
| `spider-hub-locations.conf` | Đoạn `location` dùng chung của hai site (`/api/` và `/`). |
| `nginx-upgrade-map.conf` | Map header WebSocket upgrade (đặt ở ngữ cảnh http, một lần). |
