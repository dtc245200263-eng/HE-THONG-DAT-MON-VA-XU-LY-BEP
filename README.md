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
* **Dịch vụ đặt món (Order API):** Tiếp nhận yêu cầu đặt món qua HTTP/REST, kiểm tra dữ liệu đầu vào, lưu thông tin đơn và đưa đơn vào hàng đợi thông điệp (RabbitMQ). API trả `202 Accepted` khi broker xác nhận đã nhận công việc; trạng thái ban đầu theo nghiệp vụ đặt món là `Pending`.
* **Bộ phận bếp (Kitchen Worker):** Nhận đơn hàng bất đồng bộ từ hàng đợi RabbitMQ, xử lý chế biến và cập nhật trạng thái theo vòng đời: `Pending` -> `Preparing` -> `Ready` (hoặc `Cancelled`).
* **Dịch vụ thông báo (Notification Service - SignalR):** Đẩy thông báo thay đổi trạng thái đơn tức thì về giao diện khách hàng.

### Sơ đồ kiến trúc mục tiêu

```text
Client -> Order API -> RabbitMQ -> Kitchen Worker -> RabbitMQ -> Notification Service -> Client
              |                         |
              +------> Database <-------+
```

---

## 2. Kiến trúc hiện tại (Đã áp dụng đến Chương 6)

Hệ thống hiện có các tiến trình Order API, Kitchen Worker, Order Client và RabbitMQ broker trong solution `HETHONGDATMONVAXULYBEP.slnx`. REST và GraphQL phục vụ truy cập từ client; RabbitMQ tách rời việc nhận đơn và chế biến; SignalR đẩy trạng thái bếp về client. Dữ liệu đơn hiện vẫn được giữ tạm trong bộ nhớ:

1. **`src/Order.Api` (ASP.NET Core Minimal API, RabbitMQ producer/consumer & SignalR Hub):**
   * Chạy trên `.NET 10` (`net10.0`), tách bạch DTO (`Contracts/OrderContracts.cs`), lưu trữ bộ nhớ (`Services/InMemoryOrderStore.cs`), publisher (`Services/RabbitMqOrderPublisher.cs`), consumer cập nhật trạng thái (`Services/OrderStatusConsumer.cs`) và SignalR Hub (`Hubs/OrderHub.cs`).
   * Cung cấp các endpoint RESTful chuẩn kèm mã trạng thái HTTP và cấu trúc lỗi `ApiError`:

| Phương thức | Đường dẫn (URI) | Vai trò | Phản hồi thành công | Phản hồi lỗi |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/` | Kiểm tra trạng thái hoạt động của service | `200 OK` | — |
| `GET` | `/menu` | Xem danh sách món ăn và tình trạng còn/hết món | `200 OK` | — |
| `POST` | `/orders` | Tạo đơn (`Pending`), gửi công việc bền vững vào RabbitMQ và trả về trước khi bếp xử lý xong | `202 Accepted` | `400 Bad Request` (dữ liệu/priority sai), `503 Service Unavailable` (broker không sẵn sàng) |
| `GET` | `/orders` | Lấy danh sách đơn hàng (hỗ trợ lọc `?status=...`) | `200 OK` | `400 Bad Request` |
| `GET` | `/orders/{id}` | Tra cứu chi tiết đơn hàng theo mã `Guid` | `200 OK` | `404 Not Found` |
| `POST` | `/graphql` | Truy vấn linh hoạt danh sách đơn món hoặc thực đơn theo trường được yêu cầu | `200 OK` | `400 Bad Request` |

   * **RabbitMQ producer:** Gửi `KitchenOrderMessage` đến queue durable `restaurant.kitchen.orders` qua default exchange, với message persistent, publisher confirms và priority từ 0 đến 10. API trả `202 Accepted` sau broker confirm; nếu không gửi được thì xóa đơn tạm khỏi kho và trả `503`. Trường `Priority` là bài tập mở rộng Chương 6.

   * **RabbitMQ consumer:** Lắng nghe queue durable `restaurant.orders.status-updates` với manual ACK. Consumer cập nhật trạng thái hợp lệ, phát SignalR và chỉ ACK sau khi đã xử lý xong; lỗi xử lý sẽ NACK/requeue. Các sự kiện trùng được xử lý lặp an toàn ở mức trạng thái.

   * **SignalR Hub (`/hubs/order-notification`):** Cung cấp phương thức `WatchOrder(orderId)` để gom kết nối của máy khách vào nhóm riêng `order:{id}` và đẩy sự kiện `OrderStatusChanged` (`Pending` -> `Preparing` -> `Ready`, hoặc `Cancelled` nếu xử lý lỗi).

   * **GraphQL tối giản (`POST /graphql`):** Cung cấp root field `orders` và `menu`; máy khách mô tả các trường cần nhận. Executor kiểm tra trường hỗ trợ và trả `400 Bad Request` khi truy vấn rỗng hoặc yêu cầu trường không được công bố. Đây là triển khai học tập tương tự nội dung Chương 4, không thay thế REST cho các thao tác tạo và tra cứu tài nguyên.

2. **`src/Order.Contracts` (hợp đồng message dùng chung):**
   * Định nghĩa tên queue, `KitchenOrderMessage`, `OrderStatusUpdateMessage` và mức ưu tiên tối đa để producer/consumer thống nhất payload.

3. **`src/Kitchen.Worker` (dịch vụ xử lý nền):**
   * Là RabbitMQ consumer độc lập, khai báo cùng durable queue, `prefetchCount=1` và `autoAck:false`.
   * Xử lý competing consumers, ghi log mức ưu tiên, mô phỏng chế biến, gửi trạng thái qua queue status riêng rồi mới ACK công việc. Message sai định dạng bị NACK không requeue; lỗi chế biến chuyển đơn sang `Cancelled`; nếu không gửi được status thì NACK/requeue công việc.

4. **`src/Order.Client` (Console Application):**
   * Là ứng dụng console tương tác, người dùng chọn chức năng và nhập dữ liệu trực tiếp từ bàn phím; không tự tạo đơn mẫu khi khởi động.
   * Các chức năng gồm xem thực đơn, nhập thông tin tạo đơn, xem danh sách/lọc đơn, tra cứu chi tiết và theo dõi trạng thái qua SignalR, truy vấn danh sách đơn bằng GraphQL.

5. **`src/Kitchen.GrpcService` (mẫu độc lập của Chương 5):**
   * Giữ lại hợp đồng `.proto` và ví dụ gRPC đã học. Luồng đặt món hiện tại chuyển qua RabbitMQ theo Chương 6; Kitchen Worker không gọi trực tiếp dịch vụ gRPC.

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

2. **Khởi chạy RabbitMQ:** Cần cài Docker và khởi động daemon trước:
   ```bash
   docker run --name restaurant-rabbitmq --rm -p 5672:5672 -p 15672:15672 rabbitmq:3-management
   ```
   Broker AMQP lắng nghe tại `localhost:5672`; trang quản trị tại `http://localhost:15672` (tài khoản mặc định `guest`/`guest`).

3. **Khởi chạy Order API:** Mở terminal thứ hai:
   ```bash
   dotnet run --project src/Order.Api --urls http://localhost:5000
   ```
   REST API và SignalR Hub sẵn sàng tại `http://localhost:5000`. Cấu hình RabbitMQ nằm trong `src/Order.Api/appsettings.json`.

4. **Khởi chạy Kitchen Worker:** Mở terminal thứ ba:
   ```bash
   dotnet run --project src/Kitchen.Worker
   ```
   Có thể chạy nhiều tiến trình Kitchen Worker cùng lúc để quan sát RabbitMQ phân phối mỗi message cho một consumer trong nhóm cạnh tranh.

5. **Khởi chạy Order Client tương tác:** Mở terminal thứ tư:
   ```bash
   dotnet run --project src/Order.Client -- http://localhost:5000
   ```
   Dùng bàn phím chọn chức năng trên menu. Khi tạo đơn, nhập tên khách hàng, mã món, số lượng và độ ưu tiên; client nhận `202 Accepted`, rồi theo dõi cập nhật trạng thái do bếp gửi qua RabbitMQ và SignalR. Các giá trị không hợp lệ có thể nhập để kiểm tra phản hồi lỗi của API.

> Chương 6 dùng hai durable queue với default exchange để giữ luồng đặt món và phản hồi trạng thái realtime. Queue status là phần thích nghi cho yêu cầu đề tài; exchange fanout/Notification Service độc lập thuộc nội dung tiếp theo. API dùng `Pending` thay cho ví dụ `Processing` vì đó là trạng thái nghiệp vụ trong đề tài. Database bền vững, outbox và idempotency vẫn chưa có; vì vậy lưu đơn trong API là tạm thời, còn RabbitMQ cung cấp at-least-once chứ không đảm bảo exactly-once.

---

## 4. Lộ trình phát triển 9 tuần (1 commit / tuần)

* **Tuần 1:** Khởi tạo solution `HETHONGDATMONVAXULYBEP.slnx`, cấu hình môi trường `.NET 10` và tổ chức 2 project `Order.Api`, `Order.Client` *(Hoàn thành)*.
* **Tuần 2:** Xây dựng RESTful Minimal API (`GET /menu`, `POST /orders`, `GET /orders`, `GET /orders/{id}`), chuẩn hóa DTO, mã lỗi HTTP (`200`, `201`, `400`, `404`) và Console Client kiểm thử *(Hoàn thành; `POST /orders` được nâng lên `202 Accepted` khi thêm xử lý bất đồng bộ ở Chương 6)*.
* **Tuần 3:** Tích hợp SignalR Hub (`/hubs/order-notification`), phân nhóm `order:{id}` và đẩy thông báo trạng thái đơn hàng (`Pending` -> `Preparing` -> `Ready`) theo thời gian thực *(Hoàn thành)*.
* **Tuần 4:** Bổ sung GraphQL tối giản bằng một điểm cuối `/graphql`, cho phép máy khách chọn trường khi truy vấn `orders` và `menu` *(Hoàn thành)*.
* **Tuần 5:** Bổ sung `Kitchen.GrpcService`, hợp đồng `.proto`, client stub, xử lý server-streaming trạng thái, deadline, cancellation và lỗi gRPC *(Hoàn thành - Chương 5)*.
* **Tuần 6:** Tích hợp RabbitMQ, shared message contracts, `202 Accepted`, durable queue/message, priority, `Kitchen.Worker`, manual ACK/NACK và competing consumers *(Hoàn thành - Chương 6)*.
* **Tuần 7:** Kết nối cơ sở dữ liệu bền vững (PostgreSQL/SQL Server), thay thế lưu trữ tạm trong bộ nhớ *(Kế hoạch)*.
* **Tuần 8:** Tách sự kiện trạng thái qua exchange fanout và Notification Service; bổ sung idempotency/retry/DLQ *(Kế hoạch - nội dung bài sau)*.
* **Tuần 9:** Đóng gói Docker cho từng service, cấu hình `docker-compose.yml` và hoàn thiện báo cáo *(Kế hoạch)*.