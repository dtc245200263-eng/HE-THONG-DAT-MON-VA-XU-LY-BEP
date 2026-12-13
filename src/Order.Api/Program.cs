using Grpc.Net.Client;
using Order.Api.Contracts;
using Order.Api.Hubs;
using Order.Api.Services;
using Order.Kitchen.Grpc;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<InMemoryOrderStore>();
builder.Services.AddSignalR();
var kitchenGrpcAddress = builder.Configuration["KitchenGrpc:Address"]
    ?? "http://localhost:5101";
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress(kitchenGrpcAddress));
builder.Services.AddSingleton(serviceProvider =>
    new KitchenService.KitchenServiceClient(
        serviceProvider.GetRequiredService<GrpcChannel>()));
builder.Services.AddSingleton<KitchenOrderProcessor>();
builder.Services.AddHostedService(serviceProvider =>
    serviceProvider.GetRequiredService<KitchenOrderProcessor>());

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

// 3. Tạo đơn và chuyển yêu cầu chế biến sang Kitchen.GrpcService
app.MapPost("/orders", (
    CreateOrderRequest request,
    InMemoryOrderStore store,
    KitchenOrderProcessor kitchenProcessor) =>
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

    var createdOrder = store.CreateOrder(request.CustomerName, menuItem, request.Quantity);

    if (!kitchenProcessor.TryEnqueue(createdOrder))
    {
        store.UpdateOrderStatus(createdOrder.Id, "Cancelled");
        return Results.Json(
            new ApiError(
                "KITCHEN_PROCESSOR_UNAVAILABLE",
                "Khong the tiep nhan yeu cau xu ly don."),
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    return Results.Created($"/orders/{createdOrder.Id}", createdOrder);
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