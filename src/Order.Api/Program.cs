using Order.Api.Contracts;
using Order.Api.Hubs;
using Order.Api.Services;
using Order.Contracts;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<InMemoryOrderStore>();
builder.Services.AddSignalR();
builder.Services.AddSingleton<RabbitMqOrderPublisher>();
builder.Services.AddHostedService<OrderStatusConsumer>();

var app = builder.Build();
var graphqlExecutor = new SimpleGraphqlExecutor(
    app.Services.GetRequiredService<InMemoryOrderStore>());

// 1. Kiểm tra trạng thái API
app.MapGet("/", () => Results.Ok(new
{
    service = "Order.Api",
    status = "running"
}));

// 2. Lấy danh sách món ăn
app.MapGet("/menu", (InMemoryOrderStore store) =>
    Results.Ok(store.GetMenu()));

// 3. Tạo đơn và gửi công việc chế biến vào RabbitMQ
app.MapPost("/orders", async (
    CreateOrderRequest request,
    InMemoryOrderStore store,
    RabbitMqOrderPublisher publisher,
    ILogger<Program> logger,
    CancellationToken cancellationToken) =>
{
    if (string.IsNullOrWhiteSpace(request.CustomerName))
    {
        return Results.BadRequest(new ApiError(
            "INVALID_CUSTOMER",
            "Ten khach hang khong duoc de trong."));
    }

    if (request.Quantity <= 0)
    {
        return Results.BadRequest(new ApiError(
            "INVALID_QUANTITY",
            "So luong mon phai lon hon 0."));
    }

    if (request.Priority is < 0 or > MessagingNames.MaximumPriority)
    {
        return Results.BadRequest(new ApiError(
            "INVALID_PRIORITY",
            $"Do uu tien phai tu 0 den {MessagingNames.MaximumPriority}."));
    }

    var menuItem = store.GetMenuItem(request.MenuItemId);
    if (menuItem is null)
    {
        return Results.BadRequest(new ApiError(
            "MENU_ITEM_NOT_FOUND",
            $"Khong tim thay mon an co ma {request.MenuItemId}."));
    }

    if (!menuItem.IsAvailable)
    {
        return Results.BadRequest(new ApiError(
            "MENU_ITEM_UNAVAILABLE",
            $"Mon '{menuItem.Name}' hien tam het."));
    }

    var createdOrder = store.CreateOrder(
        request.CustomerName,
        menuItem,
        request.Quantity,
        request.Priority);

    try
    {
        await publisher.PublishAsync(createdOrder, cancellationToken);
    }
    catch (OperationCanceledException)
    {
        store.RemoveOrder(createdOrder.Id);
        throw;
    }
    catch (RabbitMqPublishException exception)
    {
        logger.LogError(
            exception,
            "Could not enqueue order {OrderId}; the order was not accepted.",
            createdOrder.Id);
        store.RemoveOrder(createdOrder.Id);
        return Results.Json(
            new ApiError(
                "MESSAGE_BROKER_UNAVAILABLE",
                "Khong the dua don vao hang doi xu ly."),
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    return Results.Accepted($"/orders/{createdOrder.Id}", createdOrder);
});

// 4. Lấy danh sách đơn (lọc tùy chọn qua query string ?status=...)
app.MapGet("/orders", (string? status, InMemoryOrderStore store) =>
{
    if (!string.IsNullOrWhiteSpace(status) &&
        !InMemoryOrderStore.ValidStatuses.Contains(status.Trim(), StringComparer.OrdinalIgnoreCase))
    {
        return Results.BadRequest(new ApiError(
            "INVALID_STATUS",
            $"Trang thai khong hop le. Cac gia tri ho tro: {string.Join(", ", InMemoryOrderStore.ValidStatuses)}."));
    }

    return Results.Ok(store.GetOrders(status));
});

// 5. Tra cứu chi tiết một đơn món theo Id
app.MapGet("/orders/{id:guid}", (Guid id, InMemoryOrderStore store) =>
{
    var order = store.GetOrderById(id);
    if (order is null)
    {
        return Results.NotFound(new ApiError(
            "ORDER_NOT_FOUND",
            $"Khong tim thay don hang voi ma {id}."));
    }

    return Results.Ok(order);
});

// 6. Điểm truy vấn GraphQL duy nhất cho dữ liệu tổng hợp
app.MapPost("/graphql", (GraphqlRequest request) =>
{
    var response = graphqlExecutor.Execute(request.Query);
    return response.HasErrors
        ? Results.BadRequest(response)
        : Results.Ok(response);
});

// 7. Ánh xạ tuyến SignalR Hub
app.MapHub<OrderHub>("/hubs/order-notification");

app.Run();