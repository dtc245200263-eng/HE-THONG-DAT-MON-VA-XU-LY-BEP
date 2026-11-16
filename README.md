# Đề tài 04: Hệ thống đặt món và xử lý tại bếp

| Thông tin | Chi tiết |
| :--- | :--- |
| **Học phần** | Phát triển ứng dụng phân tán |
| **Sinh viên thực hiện** | Hứa Văn Quyết |
| **Mã sinh viên** | DTC245200263 |
| **Email** | dtc245200263@ictu.edu.vn |
| **Nền tảng công nghệ** | C# / .NET 10 (`net10.0`) - ASP.NET Core Minimal API |

---

## 1. Tổng quan đề tài & Kiến trúc hệ thống

Dự án xây dựng hệ thống phân tán phục vụ quy trình đặt món ăn và điều phối chế biến tại bếp theo thời gian thực:

* **Khách hàng (Client):** Xem danh mục thực đơn, gửi yêu cầu đặt món và theo dõi trạng thái xử lý đơn hàng.
* **Dịch vụ đặt món (Order API):** Tiếp nhận yêu cầu đặt món qua HTTP/REST, kiểm tra dữ liệu đầu vào, lưu thông tin đơn và đưa đơn vào hàng đợi thông điệp (RabbitMQ).
* **Bộ phận bếp (Kitchen Worker):** Nhận đơn hàng bất đồng bộ từ hàng đợi RabbitMQ, xử lý chế biến và cập nhật trạng thái theo vòng đời: `Pending` -> `Preparing` -> `Ready` (hoặc `Cancelled`).
* **Dịch vụ thông báo (Notification Service - SignalR):** Lắng nghe sự kiện thay đổi trạng thái đơn từ RabbitMQ và đẩy thông báo tức thì về giao diện khách hàng.

### Sơ đồ kiến trúc tổng thể

```text
Client -> Order API -> RabbitMQ -> Kitchen Worker -> RabbitMQ -> Notification Service -> Client
              |                         |
              +------> Database <-------+
```

---

## 2. Trạng thái hiện tại: Giai đoạn 1 (Tuần 1 – Tuần 2)

Hiện tại dự án đã hoàn thành **Giai đoạn 1**: thiết kế hợp đồng RESTful API, tách biệt các thành phần thành 2 tiến trình độc lập trong solution `HETHONGDATMONVAXULYBEP.slnx` và giao tiếp qua mạng HTTP.

### Các thành phần đã triển khai

1. **`src/Order.Api` (ASP.NET Core Minimal API):**
   * Chạy trên nền tảng `.NET 10` (`net10.0`).
   * Tách bạch hợp đồng dữ liệu DTO (`Contracts/OrderContracts.cs`) và kho lưu trữ tạm thời trên bộ nhớ (`Services/InMemoryOrderStore.cs`).
   * Cung cấp các endpoint RESTful chuẩn kèm mã trạng thái HTTP và cấu trúc lỗi `ApiError`:

| Phương thức | Đường dẫn (URI) | Vai trò | Phản hồi thành công | Phản hồi lỗi |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/` | Kiểm tra trạng thái hoạt động của service | `200 OK` | — |
| `GET` | `/menu` | Xem danh sách món ăn và tình trạng còn/hết món | `200 OK` | — |
| `POST` | `/orders` | Tạo đơn đặt món mới (mặc định trạng thái `Pending`) | `201 Created` | `400 Bad Request` |
| `GET` | `/orders` | Lấy danh sách đơn hàng (hỗ trợ lọc `?status=...`) | `200 OK` | `400 Bad Request` |
| `GET` | `/orders/{id}` | Tra cứu chi tiết đơn hàng theo mã `Guid` | `200 OK` | `404 Not Found` |

2. **`src/Order.Client` (Console Application):**
   * Đóng vai trò máy khách độc lập sử dụng `HttpClient` để kiểm thử tự động toàn bộ các kịch bản của `Order.Api`:
     * **Kịch bản thành công:** Đọc danh sách thực đơn, tạo đơn đặt món hợp lệ, truy vấn lại chi tiết đơn vừa tạo và lọc danh sách đơn đang ở trạng thái `Pending`.
     * **Kịch bản lỗi:** Kiểm thử phản hồi `400 Bad Request` khi dữ liệu không hợp lệ (tên khách hàng rỗng) và `404 Not Found` khi tra cứu mã đơn không tồn tại.

---

## 3. Hướng dẫn cài đặt và chạy thử nghiệm

### Yêu cầu môi trường
* .NET 10 SDK (`dotnet --version >= 10.0.x`)
* Visual Studio 2022/2026 hoặc Visual Studio Code

### Các bước khởi chạy
1. **Khôi phục và biên dịch toàn bộ solution:**
   ```bash
   dotnet build
   ```

2. **Khởi chạy Order API:** Mở terminal thứ nhất tại thư mục gốc của project:
   ```bash
   dotnet run --project src/Order.Api --urls http://localhost:5000
   ```
   API sẽ sẵn sàng lắng nghe tại `http://localhost:5000`.

3. **Khởi chạy Order Client kiểm thử:** Mở terminal thứ hai:
   ```bash
   dotnet run --project src/Order.Client -- http://localhost:5000
   ```
   Chương trình sẽ tự động thực hiện các ca kiểm thử và in kết quả chi tiết lên màn hình console.

---

