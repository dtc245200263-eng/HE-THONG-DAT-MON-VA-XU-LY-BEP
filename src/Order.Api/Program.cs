using Microsoft.AspNetCore.SignalR;
using Order.Api.Contracts;
using Order.Api.Hubs;
using Order.Api.Services;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<InMemoryOrderStore>();
builder.Services.AddSignalR();

var app = builder.Build();

app.MapGet("/", () => Results.Ok(new
{
    service = "Order.Api",
    status = "running"
}));

app.MapGet("/menu", (InMemoryOrderStore store) =>
    Results.Ok(store.GetMenu()));

app.MapPost("/orders", (
    CreateOrderRequest request,
    InMemoryOrderStore store,
    IHubContext<OrderHub> hubContext) =>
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

    _ = SimulateKitchenProcessingAsync(createdOrder.Id, store, hubContext);

    return Results.Created($"/orders/{createdOrder.Id}", createdOrder);
});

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

app.MapHub<OrderHub>("/hubs/order-notification");

app.Run();

static async Task SimulateKitchenProcessingAsync(
    Guid orderId,
    InMemoryOrderStore store,
    IHubContext<OrderHub> hubContext)
{
    await Task.Delay(TimeSpan.FromSeconds(1));
    await UpdateAndNotifyAsync(orderId, "Preparing", store, hubContext);

    await Task.Delay(TimeSpan.FromSeconds(2));
    await UpdateAndNotifyAsync(orderId, "Ready", store, hubContext);
}

static async Task UpdateAndNotifyAsync(
    Guid orderId,
    string status,
    InMemoryOrderStore store,
    IHubContext<OrderHub> hubContext)
{
    var updatedOrder = store.UpdateOrderStatus(orderId, status);
    if (updatedOrder is null)
    {
        return;
    }

    var message = new OrderStatusMessage(
        updatedOrder.Id,
        updatedOrder.Status,
        updatedOrder.UpdatedAt);

    await hubContext.Clients
        .Group(OrderGroups.ForOrder(orderId))
        .SendAsync("OrderStatusChanged", message);
}
