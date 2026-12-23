namespace Order.Contracts;

public static class MessagingNames
{
    public const string KitchenOrdersQueue = "restaurant.kitchen.orders";
    public const string OrderStatusUpdatesQueue = "restaurant.orders.status-updates";
    public const int MaximumPriority = 10;
}

public sealed record KitchenOrderMessage(
    Guid OrderId,
    string CustomerName,
    int MenuItemId,
    string MenuItemName,
    int Quantity,
    int Priority,
    DateTimeOffset OrderedAt);

public sealed record OrderStatusUpdateMessage(
    Guid OrderId,
    string Status,
    DateTimeOffset UpdatedAt);
