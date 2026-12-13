using System.Net.Http.Json;
using Microsoft.AspNetCore.SignalR.Client;
using Order.Client.Contracts;

var apiBaseUrl = args.Length > 0 ? args[0].TrimEnd('/') : "http://localhost:5000";

using var http = new HttpClient
{
    BaseAddress = new Uri(apiBaseUrl)
};

// 1. Thiết lập kết nối SignalR tới Hub trước khi đặt món
await using var connection = new HubConnectionBuilder()
    .WithUrl($"{apiBaseUrl}/hubs/order-notification")
    .WithAutomaticReconnect()
    .Build();

var orderProcessingCompleted = new TaskCompletionSource<string>(
    TaskCreationOptions.RunContinuationsAsynchronously);

connection.On<OrderStatusMessage>("OrderStatusChanged", message =>
{
    Console.WriteLine(
        $"   [SIGNALR PUSH] Don {message.OrderId} -> {message.Status} luc {message.UpdatedAt:HH:mm:ss}");

    if (message.Status is "Ready" or "Cancelled")
    {
        orderProcessingCompleted.TrySetResult(message.Status);
    }
});

await connection.StartAsync();
Console.WriteLine($"=== DA KET NOI SIGNALR & ORDER API ({apiBaseUrl}) ===\n");

// 2. Xem danh sách món ăn (GET /menu)
var menu = await http.GetFromJsonAsync<List<MenuItemDto>>("/menu") ?? [];
Console.WriteLine("1. Danh sach mon an:");
foreach (var item in menu)
{
    var statusText = item.IsAvailable ? "Con mon" : "Tam het";
    Console.WriteLine($"   - [{item.Id}] {item.Name}: {item.Price:N0} VND ({statusText})");
}

// 3. Tạo đơn đặt món hợp lệ qua REST (POST /orders -> 201 Created)
Console.WriteLine("\n2. Gui yeu cau dat mon hop le:");
var validRequest = new CreateOrderRequest("HUA VAN QUYET", MenuItemId: 1, Quantity: 2);
var createdOrder = await SendAndHandleAsync<OrderResponse>(
    () => http.PostAsJsonAsync("/orders", validRequest));

if (createdOrder is not null)
{
    Console.WriteLine($"   -> Dat thanh cong! Ma don: {createdOrder.Id}");
    Console.WriteLine($"   -> Trang thai REST ban dau: {createdOrder.Status}");

    // 4. Đăng ký theo dõi mã đơn vừa tạo trên SignalR Hub
    await connection.InvokeAsync("WatchOrder", createdOrder.Id.ToString());
    Console.WriteLine("\n3. Dang cho thong bao trang thai tu bep (SignalR)...");

    var completed = await Task.WhenAny(
        orderProcessingCompleted.Task,
        Task.Delay(TimeSpan.FromSeconds(10)));

    if (completed != orderProcessingCompleted.Task)
    {
        Console.WriteLine("   -> Qua thoi gian cho thong bao Ready.");
    }
    else if (await orderProcessingCompleted.Task == "Cancelled")
    {
        Console.WriteLine("   -> Bep khong the xu ly don; trang thai da chuyen sang Cancelled.");
    }

    // 5. Đọc lại trạng thái cuối cùng bằng REST API (GET /orders/{id})
    Console.WriteLine("\n4. Kiem tra lai chi tiet don bang REST API:");
    var detail = await SendAndHandleAsync<OrderResponse>(
        () => http.GetAsync($"/orders/{createdOrder.Id}"));
    if (detail is not null)
    {
        Console.WriteLine($"   -> Khach hang: {detail.CustomerName} | Mon: {detail.MenuItemName} x{detail.Quantity} | Trang thai cuoi: {detail.Status}");
    }
}

// 6. Kiểm thử đường lỗi 400 Bad Request
Console.WriteLine("\n5. Kiem thu duong loi 400 (thieu ten khach hang):");
var invalidRequest = new CreateOrderRequest("", MenuItemId: 1, Quantity: 1);
await SendAndHandleAsync<OrderResponse>(
    () => http.PostAsJsonAsync("/orders", invalidRequest));

// 7. Kiểm thử đường lỗi 404 Not Found
Console.WriteLine("\n6. Kiem thu duong loi 404 (ma don khong ton tai):");
await SendAndHandleAsync<OrderResponse>(
    () => http.GetAsync($"/orders/{Guid.NewGuid()}"));

// 8. Chương 4: truy vấn dữ liệu theo trường bằng GraphQL
Console.WriteLine("\n7. Truy van GraphQL - danh sach don gon:");
await SendGraphqlQueryAsync(http,
    "query { orders { id customerName status } }");

Console.WriteLine("\n8. Truy van GraphQL - bang dieu khien bep:");
await SendGraphqlQueryAsync(http,
    "query { orders { id menuItemName quantity status orderedAt } }");

Console.WriteLine("\n9. Kiem thu truong GraphQL khong ho tro:");
await SendGraphqlQueryAsync(http,
    "query { orders { id secretField } }");

static async Task<T?> SendAndHandleAsync<T>(Func<Task<HttpResponseMessage>> sendAsync)
{
    using var response = await sendAsync();
    Console.WriteLine($"   [HTTP {(int)response.StatusCode} {response.StatusCode}]");

    if (response.IsSuccessStatusCode)
    {
        return await response.Content.ReadFromJsonAsync<T>();
    }

    var error = await response.Content.ReadFromJsonAsync<ApiError>();
    Console.WriteLine($"   [API ERROR] {error?.Code}: {error?.Message}");
    return default;
}

static async Task SendGraphqlQueryAsync(HttpClient http, string query)
{
    using var response = await http.PostAsJsonAsync(
        "/graphql",
        new GraphqlRequest(query));

    Console.WriteLine($"   [HTTP {(int)response.StatusCode} {response.StatusCode}]");

    var body = await response.Content.ReadFromJsonAsync<GraphqlResponse>();
    if (!response.IsSuccessStatusCode)
    {
        Console.WriteLine($"   [GRAPHQL ERROR] {string.Join(", ", body?.Errors ?? [])}");
        return;
    }

    var formattedJson = System.Text.Json.JsonSerializer.Serialize(
        body?.Data,
        new System.Text.Json.JsonSerializerOptions { WriteIndented = true });
    Console.WriteLine(formattedJson);
}