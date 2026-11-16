# Đề tài 04 - Hệ thống đặt món và xử lý tại bếp

Hệ thống cho phép khách hàng xem thực đơn, gửi yêu cầu đặt món, chuyển đơn qua hàng đợi đến bộ phận bếp xử lý và nhận thông báo cập nhật trạng thái đơn theo thời gian thực.

## 1. Kiến trúc hiện tại (Tuần 1 – Tuần 2)

Ở giai đoạn nền tảng, hệ thống được tách thành **2 tiến trình độc lập** giao tiếp qua mạng bằng mô hình **Yêu cầu – Phản hồi (Request–Response)** trên nền HTTP/REST (.NET 10), sử dụng dữ liệu lưu tạm trong bộ nhớ (in-memory):

* **`src/Order.Api` (Máy chủ):** ASP.NET Core Minimal API cung cấp các endpoint quản lý thực đơn và đơn đặt món.
* **`src/Order.Client` (Máy khách dòng lệnh):** Ứng dụng Console sử dụng `HttpClient` để gửi yêu cầu HTTP, đọc DTO kết quả và xử lý lỗi nghiệp vụ (`ApiError`).

## 2. Hợp đồng RESTful API

| Phương thức & URI | Chức năng | Phản hồi thành công | Phản hồi lỗi |
| :--- | :--- | :--- | :--- |
| `GET /` | Kiểm tra trạng thái hoạt động của API | `200 OK` | — |
| `GET /menu` | Lấy danh sách món ăn | `200 OK` (`List<MenuItemDto>`) | — |
| `POST /orders` | Tạo đơn đặt món mới (trạng thái mặc định `Pending`) | `201 Created` (`OrderResponse`) | `400 Bad Request` (`ApiError`) |
| `GET /orders` | Lấy danh sách đơn (hỗ trợ lọc `?status=Pending`) | `200 OK` (`List<OrderResponse>`) | `400 Bad Request` (`ApiError`) |
| `GET /orders/{id}` | Tra cứu chi tiết và trạng thái đơn theo mã | `200 OK` (`OrderResponse`) | `404 Not Found` (`ApiError`) |

## 3. Hướng dẫn biên dịch và chạy thử

### Yêu cầu môi trường
* **.NET 10 SDK** (đã cấu hình cố định qua `global.json`).

### Các bước thực hiện
1. **Biên dịch toàn bộ solution:**
   ```bash
   dotnet build HETHONGDATMONVAXULYBEP.slnx