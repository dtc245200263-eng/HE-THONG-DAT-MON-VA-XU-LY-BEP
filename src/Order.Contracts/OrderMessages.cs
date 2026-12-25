namespace Order.Contracts;

public static class MessagingNames
{
    public const string OrderEventsExchange = "restaurant.order.events";
    public const string KitchenOrdersQueue = "restaurant.kitchen.orders";
    public const string OrderStatusProjectionQueue = "restaurant.orders.status-projection";
    public const string NotificationQueue = "restaurant.notifications.order-events";
    public const string AnalyticsQueue = "restaurant.analytics.order-events";
    public const string OrderReceivedRoutingKey = "order.received";
    public const string OrderStatusChangedRoutingKey = "order.status-changed";
    public const int MaximumPriority = 10;
}

public sealed record OrderReceivedEvent(
    Guid EventId,
    Guid OrderId,
    string CustomerName,
    int MenuItemId,
    string MenuItemName,
    int Quantity,
    int Priority,
    DateTimeOffset OrderedAt);

public sealed record OrderStatusChangedEvent(
    Guid EventId,
    Guid OrderId,
    string Status,
    DateTimeOffset UpdatedAt);
