namespace Order.Client.Contracts;

public sealed record MenuItemDto(
    int Id,
    string Name,
    decimal Price,
    bool IsAvailable);

public sealed record CreateOrderRequest(
    string CustomerName,
    int MenuItemId,
    int Quantity,
    int Priority = 0);

public sealed record OrderResponse(
    Guid Id,
    string CustomerName,
    int MenuItemId,
    string MenuItemName,
    int Quantity,
    decimal TotalPrice,
    DateTimeOffset OrderedAt,
    DateTimeOffset UpdatedAt,
    string Status,
    int Priority = 0);

public sealed record OrderNotification(
    Guid EventId,
    Guid OrderId,
    string Status,
    DateTimeOffset UpdatedAt);

public sealed record ApiError(
    string Code,
    string Message);

public sealed record GraphqlRequest(string Query);

public sealed record GraphqlResponse(
    System.Text.Json.JsonElement? Data,
    string[]? Errors);