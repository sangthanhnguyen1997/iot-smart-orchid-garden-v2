# Hệ Thống Giám Sát & Điều Khiển Vi Khí Hậu Vườn Lan Thông Minh (IoT v2)

> **Repo:** `iot-smart-orchid-garden-v2`  
> **Live Dashboard:** `https://v2.iotptit.site`  
> **Học phần áp dụng:** Kỹ năng làm việc nhóm (`SKD1102` – Nhóm 10, Lớp `SKD1102_02`) & IoT và Ứng dụng — Học viện Công nghệ Bưu chính Viễn thông (PTIT).

---

## 1. Giới thiệu & Nâng cấp ở phiên bản v2

So với bản demo v1 (chỉ giám sát và điều khiển cơ bản, chưa có xác thực), phiên bản **v2** tập trung hoàn thiện bảo mật, phân quyền và khả năng truy vết vận hành:

* **Xác thực người dùng & Phiên làm việc:** Đăng nhập bằng tài khoản, mật khẩu lưu dạng băm (`salt + SHA-256`, so sánh hằng thời gian), phiên làm việc có thời hạn (`SESSION_TTL_HOURS`, mặc định 24 giờ) và tự động yêu cầu đăng nhập lại khi hết phiên.
* **Phân quyền 03 vai trò (RBAC):**
  * **Người giám sát (`viewer`):** Chỉ xem số liệu thời gian thực, biểu đồ, lịch sử và thống kê 24h.
  * **Người vận hành (`operator`):** Xem dữ liệu + bật/tắt Relay (phun sương, quạt gió) và chuyển chế độ Automatic / Manual.
  * **Quản trị viên (`admin`):** Toàn quyền — cấu hình 9 tham số ngưỡng/Timer, quản lý tài khoản người dùng và xem nhật ký truy vết thao tác.
* **Bảo vệ API, WebSocket & MQTT:**
  * Khóa toàn bộ API điều khiển, cấu hình và quản trị (`401 Unauthorized` khi chưa đăng nhập, `403 Forbidden` khi sai vai trò).
  * Kiểm tra `Origin` (`ALLOWED_ORIGINS`) và xác thực phiên trước khi nâng cấp kết nối WebSocket (`/ws`).
  * Đọc thông tin `MQTT_USER` / `MQTT_PASS` từ biến môi trường; tách thông tin Wi-Fi/MQTT của ESP32-S3 ra tệp `config.h` (không commit lên GitHub).
* **Nhật ký truy vết thao tác (`audit_logs`):** Ghi nhận thời điểm, người dùng, vai trò và chi tiết cho đăng nhập/đăng xuất, điều khiển thiết bị, sửa cấu hình và quản lý tài khoản.

---

## 2. Kiến trúc hệ thống

| Tầng | Công nghệ & Thành phần chính |
| :--- | :--- |
| **Tầng biên (Edge Node)** | ESP32-S3, cảm biến DHT11 (nhiệt độ, độ ẩm), LDR (ánh sáng), 02 kênh Relay (phun sương, quạt gió), màn hình TFT SPI 320×240px, 03 nút nhấn vật lý (debounce `60ms`, khóa nhiễu xung Relay `500ms`), bộ nhớ đệm Offline `LittleFS` (tối đa 100 bản ghi JSONL). |
| **Cloud Server (Backend)** | Go (`v1.23`), nhúng trực tiếp MQTT Broker (`mochi-mqtt v2` cổng `:1883`), cơ sở dữ liệu nhúng SQLite (xoay vòng 30.000 mẫu), tính chỉ số nông học **VPD** (phương trình Tetens), thống kê 24h, Auth/RBAC & Audit Log. |
| **Web Dashboard (Frontend)** | HTML, Tailwind CSS, Chart.js, WebSocket thời gian thực (`Zero-Polling`), nhúng trực tiếp vào file thực thi Go qua `//go:embed index.html`. Giao diện tự động chỉ hiển thị các khối chức năng đúng với vai trò đang đăng nhập. |
| **Triển khai (DevOps)** | Docker Multi-stage Build trên nền `alpine:3.20` (gọn nhẹ), triển khai trên VPS Debian 12 sau Nginx Reverse Proxy & SSL Let's Encrypt. |

---

## 3. Cấu trúc thư mục

```text
IOT_orchid-v2/
├── Dockerfile                  # Build đa tầng Golang -> Alpine gọn nhẹ
├── go.mod                      # Khai báo module & thư viện Go
├── main.go                     # Backend Go v2 (MQTT, SQLite, VPD, Auth/RBAC, Audit Log)
├── index.html                  # Web Dashboard v2 (ẩn/hiện động theo 3 vai trò)
├── firmware_esp32s3_v2.ino     # Firmware ESP32-S3 v2
├── config.h.example            # Mẫu cấu hình Wi-Fi/MQTT (copy thành config.h, không commit)
├── .gitignore                  # Bỏ qua config.h, .env, data/, *.db và script cục bộ
└── README.md                   # Tài liệu tổng quan dự án
```

---

## 4. Hướng dẫn chạy thử nhanh bằng Docker

### Trên Windows (`cmd.exe`)
```cmd
docker build -t orchid-server:v2 .
docker run -d --name orchid-v2 -p 1883:1883 -p 8080:8080 -v "%cd%\data:/data" -e MQTT_USER=vuonlan -e MQTT_PASS=VuonLan@2026 -e ALLOWED_ORIGINS=http://localhost:8080,[https://iotptit.site](https://iotptit.site) orchid-server:v2
```

### Trên Linux / macOS
```bash
docker build -t orchid-server:v2 .
docker run -d --name orchid-v2 \
  -p 1883:1883 -p 8080:8080 \
  -v $(pwd)/data:/data \
  -e MQTT_USER=vuonlan \
  -e MQTT_PASS=VuonLan@2026 \
  -e ALLOWED_ORIGINS=http://localhost:8080,[https://iotptit.site](https://iotptit.site) \
  orchid-server:v2
```

Truy cập giao diện tại `http://localhost:8080`.

### Tài khoản kiểm thử mặc định (lần khởi tạo đầu tiên)
* **Quản trị viên (`admin`):** `admin` / `Admin@2026`
* **Người vận hành (`operator`):** `operator` / `Operator@2026`
* **Người giám sát (`viewer`):** `viewer` / `Viewer@2026`

*(Khuyến nghị đổi mật khẩu qua biến môi trường `ADMIN_PASS`, `OPERATOR_PASS`, `VIEWER_PASS` khi triển khai thực tế.)*

---

## 5. Kịch bản kiểm thử chính (15/15)

* **Vận hành (V1–V6):** Auto bật/tắt quạt & phun sương theo ngưỡng; Manual điều khiển qua Web & nút cứng đồng bộ hai chiều; chuyển chế độ và cập nhật 9 tham số qua MQTT Retained.
* **Sự cố (S1–S4):** Mất Wi-Fi 60s lưu đệm `LittleFS` và đẩy bù; mất nguồn nạp lại cấu hình; rút dây cảm biến lọc `NaN`; đóng/ngắt tải liên tục không gây nhiễu nút nhấn.
* **Bảo mật (B1–B5):** API điều khiển chưa đăng nhập (`401`); `viewer` gửi lệnh điều khiển (`403`); `operator` sửa cấu hình (`403`); hết phiên tự đăng xuất về màn hình login; chặn WebSocket từ `Origin` không hợp lệ.

---

## 6. Thành viên Nhóm 10 (`SKD1102_02`)

| STT | Họ và tên | Mã SV | Vai trò phụ trách |
| :---: | :--- | :--- | :--- |
| 1 | Đào Minh Tùng | K25DTCN191 | Trưởng nhóm — Kiến trúc, phân quyền, review & duyệt |
| 2 | Đỗ Thanh Hà | K25DTCN152 | Thư ký — Kịch bản kiểm thử, biên tập báo cáo & thuyết trình |
| 3 | Vũ Thị Lan Phương | K25DTCN187 | Tài liệu nền, chuẩn hóa hồ sơ & đánh giá thành viên |
| 4 | Nguyễn Thanh Sáng | K25DTCN188 | Phần cứng ESP32-S3, chống nhiễu & Firmware v2 |
| 5 | Phạm Thành Nam | K24DTCN075 | Linh kiện, lắp mạch, thực nghiệm, video demo & hậu cần |
| 6 | Nguyễn Hoàng Hải | K25DTCN134 | Go Backend, xác thực/RBAC, Docker & triển khai VPS |
| 7 | Nguyễn Minh Hoàng | K25DTCN135 | Web Dashboard theo vai trò, sơ đồ & thiết kế slide |



