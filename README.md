# Đề tài 04: Hệ thống đặt món và xử lý tại bếp

| Thông tin | Chi tiết |
| :--- | :--- |
| **Học phần** | Phát triển ứng dụng phân tán |
| **Sinh viên thực hiện** | Hứa Văn Quyết |
| **Mã sinh viên** | DTC245200263 |
| **Email** | dtc245200263@ictu.edu.vn |
| **Thời lượng thực hiện** | 9 tuần (1 commit / tuần) |
| **Nền tảng công nghệ** | C# / .NET 10 (`net10.0`) - ASP.NET Core Minimal API, gRPC & SignalR |

---

## 1. Tổng quan đề tài & Kiến trúc mục tiêu

Dự án xây dựng hệ thống phân tán phục vụ quy trình đặt món ăn và điều phối chế biến tại bếp theo thời gian thực:

* **Khách hàng (Client):** Xem danh mục thực đơn, gửi yêu cầu đặt món và theo dõi trạng thái xử lý đơn hàng.
* **Dịch vụ đặt món (Order API):** Tiếp nhận yêu cầu đặt món qua HTTP/REST, kiểm tra dữ liệu đầu vào, lưu thông tin đơn và đưa đơn vào hàng đợi thông điệp (RabbitMQ).
* **Bộ phận bếp (Kitchen Worker):** Nhận đơn hàng bất đồng bộ từ hàng đợi RabbitMQ, xử lý chế biến và cập nhật trạng thái theo vòng đời: `Pending` -> `Preparing` -> `Ready` (hoặc `Cancelled`).
* **Dịch vụ thông báo (Notification Service - SignalR):** Đẩy thông báo thay đổi trạng thái đơn tức thì về giao diện khách hàng.

### Sơ đồ kiến trúc mục tiêu

```text
Client -> Order API -> RabbitMQ -> Kitchen Worker -> RabbitMQ -> Notification Service -> Client
              |                         |
              +------> Database <-------+
```

---

## 2. Kiến trúc hiện tại (Đã áp dụng đến Chương 5)

Hệ thống hiện có 3 tiến trình độc lập trong solution `HETHONGDATMONVAXULYBEP.slnx`. REST và GraphQL phục vụ truy cập từ client; Order API gọi dịch vụ bếp nội bộ bằng gRPC server-streaming; SignalR đẩy trạng thái đến client. Dữ liệu vẫn được giữ tạm trong bộ nhớ:

1. **`src/Order.Api` (ASP.NET Core Minimal API, gRPC client & SignalR Hub):**
   * Chạy trên `.NET 10` (`net10.0`), tách bạch DTO (`Contracts/OrderContracts.cs`), lưu trữ bộ nhớ (`Services/InMemoryOrderStore.cs`), dịch vụ xử lý gRPC nền (`Services/KitchenOrderProcessor.cs`) và SignalR Hub (`Hubs/OrderHub.cs`).
   * Cung cấp các endpoint RESTful chuẩn kèm mã trạng thái HTTP và cấu trúc lỗi `ApiError`:

| Phương thức | Đường dẫn (URI) | Vai trò | Phản hồi thành công | Phản hồi lỗi |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/` | Kiểm tra trạng thái hoạt động của service | `200 OK` | — |
| `GET` | `/menu` | Xem danh sách món ăn và tình trạng còn/hết món | `200 OK` | — |
| `POST` | `/orders` | Tạo đơn (`Pending`) và gửi yêu cầu chế biến đến dịch vụ bếp qua gRPC | `201 Created` | `400 Bad Request` |
| `GET` | `/orders` | Lấy danh sách đơn hàng (hỗ trợ lọc `?status=...`) | `200 OK` | `400 Bad Request` |
| `GET` | `/orders/{id}` | Tra cứu chi tiết đơn hàng theo mã `Guid` | `200 OK` | `404 Not Found` |
| `POST` | `/graphql` | Truy vấn linh hoạt danh sách đơn món hoặc thực đơn theo trường được yêu cầu | `200 OK` | `400 Bad Request` |

   * **gRPC client:** Gửi đơn đến `Kitchen.GrpcService` qua hợp đồng `src/Kitchen.GrpcService/Protos/kitchen.proto`. API đọc luồng trạng thái, cập nhật kho đơn và xử lý lỗi RPC bằng cách ghi log, chuyển đơn sang `Cancelled`; mỗi lời gọi có deadline và nhận cancellation token khi API dừng.

   * **SignalR Hub (`/hubs/order-notification`):** Cung cấp phương thức `WatchOrder(orderId)` để gom kết nối của máy khách vào nhóm riêng `order:{id}` và đẩy sự kiện `OrderStatusChanged` (`Pending` -> `Preparing` -> `Ready`, hoặc `Cancelled` nếu xử lý lỗi).

   * **GraphQL tối giản (`POST /graphql`):** Cung cấp root field `orders` và `menu`; máy khách mô tả các trường cần nhận. Executor kiểm tra trường hỗ trợ và trả `400 Bad Request` khi truy vấn rỗng hoặc yêu cầu trường không được công bố. Đây là triển khai học tập tương tự nội dung Chương 4, không thay thế REST cho các thao tác tạo và tra cứu tài nguyên.

2. **`src/Kitchen.GrpcService` (dịch vụ gRPC nội bộ):**
   * Lắng nghe gRPC trên HTTP/2 tại `http://localhost:5101`.
   * Triển khai unary request/server-streaming response `PrepareOrder`: nhận hợp đồng protobuf rồi gửi các trạng thái `Preparing` và `Ready` về Order API. Thời gian chờ chỉ mô phỏng hoạt động bếp để phục vụ bài thực hành.

3. **`src/Order.Client` (Console Application):**
   * Sử dụng song song `HttpClient` và `HubConnection` (`Microsoft.AspNetCore.SignalR.Client`):
     * Mở kết nối SignalR, gọi `GET /menu`, tạo đơn qua `POST /orders`, tham gia nhóm `WatchOrder` để nhận thông báo trạng thái từ bếp, sau đó đối chiếu lại bằng `GET /orders/{id}`.
     * Kiểm thử các trường hợp lỗi nghiệp vụ `400 Bad Request` (thiếu tên khách hàng) và `404 Not Found` (mã đơn không tồn tại).
     * Gửi hai truy vấn GraphQL với tập trường khác nhau để minh họa máy khách chỉ nhận dữ liệu cần dùng.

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

2. **Khởi chạy Kitchen gRPC Service:** Mở terminal thứ nhất tại thư mục gốc của project:
   ```bash
   dotnet run --project src/Kitchen.GrpcService
   ```
   Dịch vụ gRPC lắng nghe HTTP/2 tại `http://localhost:5101`.

3. **Khởi chạy Order API:** Mở terminal thứ hai:
   ```bash
   dotnet run --project src/Order.Api --urls http://localhost:5000
   ```
   REST API và SignalR Hub sẵn sàng tại `http://localhost:5000`. Địa chỉ gRPC mặc định được cấu hình trong `src/Order.Api/appsettings.json`.

4. **Khởi chạy Order Client kiểm thử:** Mở terminal thứ ba:
   ```bash
   dotnet run --project src/Order.Client -- http://localhost:5000
   ```
   Chương trình sẽ kết nối SignalR, tạo đơn mẫu, nhận trạng thái do dịch vụ bếp gửi qua gRPC và được Order API đẩy tới client theo thời gian thực.

> Bước Chương 5 hiện dùng gRPC trực tiếp để học giao tiếp dịch vụ–dịch vụ. RabbitMQ, database bền vững và Notification Service độc lập trong sơ đồ kiến trúc mục tiêu chưa được triển khai; không xem gRPC là phần thay thế cho hàng đợi của kiến trúc cuối.

---

## 4. Lộ trình phát triển 9 tuần (1 commit / tuần)

* **Tuần 1:** Khởi tạo solution `HETHONGDATMONVAXULYBEP.slnx`, cấu hình môi trường `.NET 10` và tổ chức 2 project `Order.Api`, `Order.Client` *(Hoàn thành)*.
* **Tuần 2:** Xây dựng RESTful Minimal API (`GET /menu`, `POST /orders`, `GET /orders`, `GET /orders/{id}`), chuẩn hóa DTO, mã lỗi HTTP (`200`, `201`, `400`, `404`) và Console Client kiểm thử *(Hoàn thành)*.
* **Tuần 3:** Tích hợp SignalR Hub (`/hubs/order-notification`), phân nhóm `order:{id}` và đẩy thông báo trạng thái đơn hàng (`Pending` -> `Preparing` -> `Ready`) theo thời gian thực *(Hoàn thành)*.
* **Tuần 4:** Bổ sung GraphQL tối giản bằng một điểm cuối `/graphql`, cho phép máy khách chọn trường khi truy vấn `orders` và `menu` *(Hoàn thành)*.
* **Tuần 5:** Bổ sung `Kitchen.GrpcService`, hợp đồng `.proto`, client stub, xử lý server-streaming trạng thái, deadline, cancellation và lỗi gRPC *(Hoàn thành - Chương 5)*.
* **Tuần 6:** Mở rộng xử lý hủy/lỗi và kết nối cơ sở dữ liệu bền vững (PostgreSQL/SQL Server), thay thế lưu trữ tạm trong bộ nhớ *(Kế hoạch)*.
* **Tuần 7:** Tích hợp RabbitMQ Message Broker, đẩy yêu cầu đặt món từ `Order.Api` vào hàng đợi *(Kế hoạch)*.
* **Tuần 8:** Chuyển phần xử lý bếp thành `Kitchen.Worker` độc lập nhận đơn từ RabbitMQ, cài đặt ACK/NACK, Idempotency và định tuyến sự kiện trạng thái *(Kế hoạch)*.
* **Tuần 9:** Kết nối thông báo qua SignalR theo kiến trúc mục tiêu, đóng gói Docker cho từng service, cấu hình `docker-compose.yml` và hoàn thiện báo cáo *(Kế hoạch)*.