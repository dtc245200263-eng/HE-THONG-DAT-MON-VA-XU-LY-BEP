using System.Net.Http.Json;
using Microsoft.AspNetCore.SignalR.Client;
using Order.Client.Contracts;

var apiBaseUrl = args.Length > 0 ? args[0].TrimEnd('/') : "http://localhost:5000";
var notificationBaseUrl = args.Length > 1 ? args[1].TrimEnd('/') : "http://localhost:5300";

using var http = new HttpClient
{
    BaseAddress = new Uri(apiBaseUrl)
};
using var notificationHttp = new HttpClient
{
    BaseAddress = new Uri(notificationBaseUrl)
};

await using var connection = new HubConnectionBuilder()
    .WithUrl($"{notificationBaseUrl}/hubs/orders")
    .WithAutomaticReconnect()
    .Build();

connection.On<OrderNotification>("OrderStatusChanged", message =>
{
    Console.WriteLine(
        $"\n[THONG BAO SIGNALR] Don {message.OrderId} -> {message.Status} luc {message.UpdatedAt:HH:mm:ss}");
    PrintPrompt();
});

await connection.StartAsync();
Console.WriteLine($"Da ket noi Order API: {apiBaseUrl}");
Console.WriteLine($"Da ket noi Notification API qua SignalR: {notificationBaseUrl}");

var isRunning = true;
while (isRunning)
{
    Console.WriteLine(
        "\n===== HE THONG DAT MON =====\n" +
        "1. Xem danh sach mon an\n" +
        "2. Tao don dat mon\n" +
        "3. Xem danh sach don hang\n" +
        "4. Tra cuu don va theo doi trang thai\n" +
        "5. Truy van don hang bang GraphQL\n" +
        "6. Xem lich su thong bao\n" +
        "0. Thoat");
    Console.Write("Chon chuc nang: ");
    var input = Console.ReadLine();
    if (input is null)
    {
        isRunning = false;
        continue;
    }

    var choice = input.Trim();

    try
    {
        switch (choice)
        {
            case "1":
                await ShowMenuAsync();
                break;
            case "2":
                await CreateOrderAsync();
                break;
            case "3":
                await ShowOrdersAsync();
                break;
            case "4":
                await ShowOrderDetailsAsync();
                break;
            case "5":
                await ShowOrdersWithGraphqlAsync();
                break;
            case "6":
                await ShowNotificationHistoryAsync();
                break;
            case "0":
                isRunning = false;
                break;
            default:
                Console.WriteLine("Lua chon khong hop le.");
                break;
        }
    }
    catch (HttpRequestException exception)
    {
        Console.WriteLine($"Khong the ket noi Order API: {exception.Message}");
    }
}

async Task ShowMenuAsync()
{
    var menu = await http.GetFromJsonAsync<List<MenuItemDto>>("/menu") ?? [];
    Console.WriteLine("\nDANH SACH MON AN");
    foreach (var item in menu)
    {
        var availability = item.IsAvailable ? "Con mon" : "Tam het";
        Console.WriteLine(
            $"[{item.Id}] {item.Name} - {item.Price:N0} VND - {availability}");
    }
}

async Task CreateOrderAsync()
{
    await ShowMenuAsync();
    Console.Write("\nTen khach hang: ");
    var customerName = Console.ReadLine() ?? string.Empty;
    var menuItemId = ReadInteger("Ma mon muon dat: ");
    var quantity = ReadInteger("So luong: ");
    var priority = ReadInteger("Do uu tien (0-10, mac dinh 0): ", defaultValue: 0);

    using var response = await http.PostAsJsonAsync(
        "/orders",
        new CreateOrderRequest(customerName, menuItemId, quantity, priority));
    PrintResponseStatus(response);

    if (!response.IsSuccessStatusCode)
    {
        await PrintApiErrorAsync(response);
        return;
    }

    var order = await response.Content.ReadFromJsonAsync<OrderResponse>();
    if (order is null)
    {
        Console.WriteLine("API tra ve phan hoi khong co du lieu don hang.");
        return;
    }

    Console.WriteLine(
        $"Da tiep nhan don {order.Id}. Trang thai: {order.Status}; tong tien: {order.TotalPrice:N0} VND.");
    await connection.InvokeAsync("WatchOrder", order.Id.ToString());
    Console.WriteLine("Dang theo doi cap nhat trang thai don qua SignalR.");
    await ShowNotificationHistoryAsync(order.Id);
}

async Task ShowOrdersAsync()
{
    Console.Write("Loc theo trang thai (Enter de xem tat ca): ");
    var status = Console.ReadLine()?.Trim();
    var path = string.IsNullOrEmpty(status)
        ? "/orders"
        : $"/orders?status={Uri.EscapeDataString(status)}";

    using var response = await http.GetAsync(path);
    PrintResponseStatus(response);
    if (!response.IsSuccessStatusCode)
    {
        await PrintApiErrorAsync(response);
        return;
    }

    var orders = await response.Content.ReadFromJsonAsync<List<OrderResponse>>() ?? [];
    if (orders.Count == 0)
    {
        Console.WriteLine("Khong co don hang nao.");
        return;
    }

    foreach (var order in orders)
    {
        PrintOrder(order);
    }
}

async Task ShowOrderDetailsAsync()
{
    Console.Write("Nhap ma don (Guid): ");
    var orderIdText = Console.ReadLine()?.Trim();
    if (!Guid.TryParse(orderIdText, out var orderId))
    {
        Console.WriteLine("Ma don khong dung dinh dang Guid.");
        return;
    }

    using var response = await http.GetAsync($"/orders/{orderId}");
    PrintResponseStatus(response);
    if (!response.IsSuccessStatusCode)
    {
        await PrintApiErrorAsync(response);
        return;
    }

    var order = await response.Content.ReadFromJsonAsync<OrderResponse>();
    if (order is null)
    {
        Console.WriteLine("API tra ve phan hoi khong co du lieu don hang.");
        return;
    }

    PrintOrder(order);
    await connection.InvokeAsync("WatchOrder", order.Id.ToString());
    Console.WriteLine("Dang theo doi cap nhat trang thai don qua SignalR.");
    await ShowNotificationHistoryAsync(order.Id);
}

async Task ShowNotificationHistoryAsync(Guid? requestedOrderId = null)
{
    var orderId = requestedOrderId;
    if (orderId is null)
    {
        Console.Write("Nhap ma don (Guid): ");
        if (!Guid.TryParse(Console.ReadLine()?.Trim(), out var parsedOrderId))
        {
            Console.WriteLine("Ma don khong dung dinh dang Guid.");
            return;
        }

        orderId = parsedOrderId;
    }

    using var response = await notificationHttp.GetAsync(
        $"/api/orders/{orderId}/notifications");
    PrintResponseStatus(response);
    if (!response.IsSuccessStatusCode)
    {
        await PrintApiErrorAsync(response);
        return;
    }

    var notifications =
        await response.Content.ReadFromJsonAsync<List<OrderNotification>>() ?? [];
    if (notifications.Count == 0)
    {
        Console.WriteLine("Chua co thong bao nao cho don hang nay.");
        return;
    }

    foreach (var notification in notifications)
    {
        Console.WriteLine(
            $"Thong bao {notification.OrderId}: {notification.Status} luc {notification.UpdatedAt:HH:mm:ss}");
    }
}

async Task ShowOrdersWithGraphqlAsync()
{
    using var response = await http.PostAsJsonAsync(
        "/graphql",
        new GraphqlRequest(
            "query { orders { id customerName menuItemName quantity priority status orderedAt } }"));
    PrintResponseStatus(response);

    var result = await response.Content.ReadFromJsonAsync<GraphqlResponse>();
    if (!response.IsSuccessStatusCode)
    {
        Console.WriteLine(
            $"[GRAPHQL ERROR] {string.Join(", ", result?.Errors ?? [])}");
        return;
    }

    Console.WriteLine(
        result?.Data?.ToString() ?? "GraphQL khong tra ve du lieu.");
}

static int ReadInteger(string prompt, int? defaultValue = null)
{
    while (true)
    {
        Console.Write(prompt);
        var input = Console.ReadLine()?.Trim();
        if (string.IsNullOrEmpty(input) && defaultValue.HasValue)
        {
            return defaultValue.Value;
        }

        if (int.TryParse(input, out var value))
        {
            return value;
        }

        Console.WriteLine("Vui long nhap mot so nguyen.");
    }
}

static void PrintResponseStatus(HttpResponseMessage response) =>
    Console.WriteLine($"[HTTP {(int)response.StatusCode} {response.StatusCode}]");

static async Task PrintApiErrorAsync(HttpResponseMessage response)
{
    var error = await response.Content.ReadFromJsonAsync<ApiError>();
    Console.WriteLine($"[API ERROR] {error?.Code}: {error?.Message}");
}

static void PrintOrder(OrderResponse order)
{
    Console.WriteLine(
        $"Don {order.Id} | {order.CustomerName} | {order.MenuItemName} x{order.Quantity} | " +
        $"{order.TotalPrice:N0} VND | {order.Status} | uu tien {order.Priority}");
}

static void PrintPrompt() => Console.Write("\nChon chuc nang: ");
