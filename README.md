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
* **Dịch vụ thông báo (`Notification.Api` - SignalR):** Đăng ký nhận sự kiện trạng thái từ RabbitMQ, lưu lịch sử thông báo và đẩy cập nhật tức thời về client.
* **Dịch vụ phân tích (`Analytics.Api`):** Đăng ký độc lập nhận sự kiện tạo đơn và đổi trạng thái để ghi log, minh họa pub/sub một-nhiều.

### Sơ đồ kiến trúc mục tiêu

```text
Client -> Order API -> RabbitMQ topic exchange -> Kitchen Worker
              |                   |                    |
              |                   +--> Analytics.Api <--+
              |                                        |
              +--> status projection <-- status event -+
                                      |
                         Notification.Api -> SignalR -> Client
```

---

## 2. Kiến trúc hiện tại (Đã áp dụng đến Chương 7)

Hệ thống có Order API, Kitchen Worker, Notification API, Analytics API, Order Client và RabbitMQ broker trong solution `HETHONGDATMONVAXULYBEP.slnx`. RabbitMQ topic exchange vừa định tuyến đơn vào queue công việc của bếp, vừa phát sự kiện đến các subscriber có queue riêng. SignalR chỉ nằm trong Notification API; Order API giữ một subscriber riêng để cập nhật trạng thái cho REST/GraphQL. Đơn hàng vẫn lưu trong bộ nhớ của Order API; lịch sử thông báo được ghi vào file JSON:

1. **`src/Order.Api` (ASP.NET Core Minimal API và RabbitMQ publisher/projection subscriber):**
   * Chạy trên `.NET 10` (`net10.0`), tách bạch DTO (`Contracts/OrderContracts.cs`), lưu trữ bộ nhớ (`Services/InMemoryOrderStore.cs`), publisher (`Services/RabbitMqOrderPublisher.cs`) và subscriber trạng thái (`Services/OrderStatusConsumer.cs`). API không giữ SignalR Hub; thông báo realtime thuộc `Notification.Api`.
   * Cung cấp các endpoint RESTful chuẩn kèm mã trạng thái HTTP và cấu trúc lỗi `ApiError`:

| Phương thức | Đường dẫn (URI) | Vai trò | Phản hồi thành công | Phản hồi lỗi |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/` | Kiểm tra trạng thái hoạt động của service | `200 OK` | — |
| `GET` | `/menu` | Xem danh sách món ăn và tình trạng còn/hết món | `200 OK` | — |
| `POST` | `/orders` | Tạo đơn (`Pending`), gửi công việc bền vững vào RabbitMQ và trả về trước khi bếp xử lý xong | `202 Accepted` | `400 Bad Request` (dữ liệu/priority sai), `503 Service Unavailable` (broker không sẵn sàng) |
| `GET` | `/orders` | Lấy danh sách đơn hàng (hỗ trợ lọc `?status=...`) | `200 OK` | `400 Bad Request` |
| `GET` | `/orders/{id}` | Tra cứu chi tiết đơn hàng theo mã `Guid` | `200 OK` | `404 Not Found` |
| `POST` | `/graphql` | Truy vấn linh hoạt danh sách đơn món hoặc thực đơn theo trường được yêu cầu | `200 OK` | `400 Bad Request` |

   * **RabbitMQ publisher:** Công bố `OrderReceivedEvent` lên topic exchange durable `restaurant.order.events`, routing key `order.received`. Queue durable `restaurant.kitchen.orders` được bind với routing key này để Worker nhận job; message persistent, có publisher confirms và priority 0–10. API trả `202 Accepted` sau broker confirm.

   * **Status projection subscriber:** Queue riêng `restaurant.orders.status-projection` bind với `order.status-changed`, cập nhật kho đơn trong bộ nhớ bằng manual ACK/NACK. Queue riêng giúp cập nhật trạng thái độc lập với Notification và Analytics.

   * **GraphQL tối giản (`POST /graphql`):** Cung cấp root field `orders` và `menu`; máy khách mô tả các trường cần nhận. Executor kiểm tra trường hỗ trợ và trả `400 Bad Request` khi truy vấn rỗng hoặc yêu cầu trường không được công bố.

2. **`src/Order.Contracts` (hợp đồng message dùng chung):**
   * Định nghĩa tên topic exchange, routing keys, queue cho từng subscriber, `OrderReceivedEvent`, `OrderStatusChangedEvent` và mức ưu tiên tối đa.

3. **`src/Kitchen.Worker` (dịch vụ xử lý nền):**
   * Là consumer độc lập trên queue công việc durable, `prefetchCount=1`, `autoAck:false`; có thể chạy nhiều worker cạnh tranh cùng một queue.
   * Mô phỏng chế biến, công bố `Preparing`/`Ready` hoặc `Cancelled` lên topic exchange rồi mới ACK job. Message sai định dạng bị NACK không requeue; lỗi publish trạng thái khiến job được NACK/requeue.

4. **`src/Notification.Api` (subscriber sự kiện và SignalR):**
   * Có queue riêng `restaurant.notifications.order-events` chỉ bind routing key `order.status-changed`; queue durable, message persistent và manual ACK.
   * Lưu thông báo idempotent vào `data/order-notifications.json` trước khi đẩy `OrderStatusChanged` đến nhóm SignalR `order:{id}`. API cung cấp `GET /api/orders/{id}/notifications` để xem lịch sử.

5. **`src/Analytics.Api` (subscriber pub/sub):**
   * Queue riêng `restaurant.analytics.order-events` bind cả `order.received` và `order.status-changed`, ghi routing key, mã sự kiện/đơn và thời điểm nhận vào log. Dừng dịch vụ không làm mất sự kiện sau khi queue durable đã được tạo.

6. **`src/Order.Client` (Console Application):**
   * Là ứng dụng console tương tác, người dùng chọn chức năng và nhập dữ liệu trực tiếp từ bàn phím; không tự tạo đơn mẫu khi khởi động.
   * Kết nối REST/GraphQL tới Order API, SignalR và lịch sử thông báo tới Notification API; hỗ trợ xem thực đơn, đặt món, tra cứu/lọc đơn và xem lịch sử sự kiện cho đơn.

7. **`src/Kitchen.GrpcService` (mẫu độc lập của Chương 5):**
   * Giữ lại hợp đồng `.proto` và ví dụ gRPC; luồng đặt món hiện tại dùng RabbitMQ.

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
   REST/GraphQL sẵn sàng tại `http://localhost:5000`. Cấu hình RabbitMQ nằm trong `src/Order.Api/appsettings.json`.

4. **Khởi chạy Kitchen Worker:** Mở terminal thứ ba:
   ```bash
   dotnet run --project src/Kitchen.Worker
   ```
   Có thể chạy nhiều tiến trình Kitchen Worker cùng lúc để quan sát RabbitMQ phân phối mỗi message cho một consumer trong nhóm cạnh tranh.

5. **Khởi chạy Notification API:** Mở terminal thứ tư trước khi tạo đơn đầu tiên:
   ```bash
   dotnet run --project src/Notification.Api --urls http://localhost:5300
   ```
   SignalR Hub chạy tại `http://localhost:5300/hubs/orders`; lịch sử thông báo nằm trong `src/Notification.Api/data/order-notifications.json`.

6. **Khởi chạy Analytics API:** Mở terminal thứ năm trước khi tạo đơn đầu tiên:
   ```bash
   dotnet run --project src/Analytics.Api
   ```
   Theo dõi log để xác nhận nhận được `order.received` và `order.status-changed`.

7. **Khởi chạy Order Client tương tác:** Mở terminal thứ sáu:
   ```bash
   dotnet run --project src/Order.Client -- http://localhost:5000 http://localhost:5300
   ```
   Dùng bàn phím chọn chức năng. Khi tạo đơn, nhập tên khách hàng, mã món, số lượng và độ ưu tiên; client nhận `202 Accepted`, sau đó nhận trạng thái từ Notification API qua SignalR.

> Chương 7 dùng topic exchange `restaurant.order.events`: `order.received` đưa job vào queue bếp và đồng thời tới Analytics; `order.status-changed` tới các queue riêng của Order API, Notification API và Analytics API. Vì vậy một subscriber dừng sau khi queue đã được tạo sẽ nhận lại message còn tồn trong durable queue khi khởi động lại. Nếu queue chưa từng được khai báo/bind thì RabbitMQ không lưu message riêng cho subscriber đó. Order API vẫn dùng bộ nhớ; Notification API lưu lịch sử JSON. Cả hai subscriber xử lý at-least-once nên cần idempotency; notification store khử trùng theo EventId. Chưa có transactional outbox, DLQ hoặc retry backoff.

### Kiểm tra pub/sub và subscriber tạm dừng

1. Khởi động đủ RabbitMQ, Order API, Worker, Notification API và Analytics API; tạo một đơn. Analytics log phải có `order.received` và `order.status-changed`; client nhận `Preparing` rồi `Ready`.
2. Dừng Notification API, tạo thêm đơn và chờ Worker xử lý; sau đó khởi động lại Notification API. Các status event được giữ trong queue durable `restaurant.notifications.order-events` và được nhận tiếp. Mở `http://localhost:5300/api/orders/{orderId}/notifications` để xem lịch sử.
3. File JSON mặc định là `src/Notification.Api/data/order-notifications.json`. Nếu ghi file thất bại tạm thời, Notification API NACK/requeue để không mất event; lỗi kéo dài như hết dung lượng có thể gây redelivery liên tục, nên hệ thống thực tế cần giới hạn retry và DLQ.

### So sánh pub/sub với gọi REST trực tiếp

| Tiêu chí | Topic exchange (đang dùng) | Worker gọi Notification API qua REST |
| :--- | :--- | :--- |
| Worker cần biết subscriber | Không; chỉ biết exchange và routing key | Có; cần URL/contract của Notification API |
| Notification API tạm dừng | Durable queue lưu sự kiện sau khi queue đã được tạo | Request lỗi hoặc cần retry tại worker |
| Thêm Analytics subscriber | Tạo queue và bind routing key; không đổi Worker | Phải sửa Worker để gọi thêm endpoint |
| Ràng buộc | Lỏng, bất đồng bộ, eventual consistency | Chặt hơn, đồng bộ theo HTTP |

Bài thực hành chọn pub/sub làm mặc định. Có thể bật biến thể REST để so sánh bằng cách đổi `StatusDelivery:Mode` trong `src/Kitchen.Worker/appsettings.json` thành `NotificationApiRest`; khi đó Worker gọi `/internal/order-status-events` trên Notification API, API gửi SignalR rồi phát lại status event lên exchange để Order API và Analytics vẫn cập nhật. Chuyển lại `RabbitMqTopic` để dùng luồng pub/sub chính. Khi dùng REST, Worker phụ thuộc trực tiếp vào Notification API và phải retry/requeue nếu dịch vụ đó không sẵn sàng.

---

## 4. Lộ trình phát triển 9 tuần (1 commit / tuần)

* **Tuần 1:** Khởi tạo solution `HETHONGDATMONVAXULYBEP.slnx`, cấu hình môi trường `.NET 10` và tổ chức 2 project `Order.Api`, `Order.Client` *(Hoàn thành)*.
* **Tuần 2:** Xây dựng RESTful Minimal API (`GET /menu`, `POST /orders`, `GET /orders`, `GET /orders/{id}`), chuẩn hóa DTO, mã lỗi HTTP (`200`, `201`, `400`, `404`) và Console Client kiểm thử *(Hoàn thành; `POST /orders` được nâng lên `202 Accepted` khi thêm xử lý bất đồng bộ ở Chương 6)*.
* **Tuần 3:** Tích hợp SignalR Hub, phân nhóm `order:{id}` và đẩy thông báo trạng thái đơn hàng (`Pending` -> `Preparing` -> `Ready`) theo thời gian thực *(Hoàn thành; Hub được tách sang Notification API ở Chương 7)*.
* **Tuần 4:** Bổ sung GraphQL tối giản bằng một điểm cuối `/graphql`, cho phép máy khách chọn trường khi truy vấn `orders` và `menu` *(Hoàn thành)*.
* **Tuần 5:** Bổ sung `Kitchen.GrpcService`, hợp đồng `.proto`, client stub, xử lý server-streaming trạng thái, deadline, cancellation và lỗi gRPC *(Hoàn thành - Chương 5)*.
* **Tuần 6:** Tích hợp RabbitMQ, shared message contracts, `202 Accepted`, durable queue/message, priority, `Kitchen.Worker`, manual ACK/NACK và competing consumers *(Hoàn thành - Chương 6)*.
* **Tuần 7:** Hoàn thiện kiến trúc pub/sub bằng topic exchange, Notification API, Analytics subscriber, queue riêng cho subscriber, SignalR và file JSON lịch sử *(Hoàn thành - Chương 7)*.
* **Tuần 8:** Kết nối cơ sở dữ liệu bền vững (PostgreSQL/SQL Server), thay thế lưu trữ đơn hàng tạm trong bộ nhớ *(Kế hoạch)*.
* **Tuần 9:** Đóng gói Docker cho từng service, cấu hình `docker-compose.yml` và hoàn thiện báo cáo *(Kế hoạch)*.