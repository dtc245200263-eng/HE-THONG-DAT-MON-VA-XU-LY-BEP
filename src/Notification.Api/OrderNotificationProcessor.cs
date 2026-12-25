using Microsoft.AspNetCore.SignalR;
using Order.Contracts;

namespace Notification.Api;

public sealed class OrderNotificationProcessor(
    NotificationStore notificationStore,
    IHubContext<OrderNotificationHub> hubContext,
    ILogger<OrderNotificationProcessor> logger)
{
    public async Task ProcessAsync(
        OrderStatusChangedEvent statusEvent,
        CancellationToken cancellationToken)
    {
        var isNewEvent = await notificationStore.SaveAsync(
            statusEvent,
            cancellationToken);
        var notification = new OrderNotification(
            statusEvent.EventId,
            statusEvent.OrderId,
            statusEvent.Status,
            statusEvent.UpdatedAt);

        await hubContext.Clients
            .Group(OrderNotificationGroups.ForOrder(statusEvent.OrderId))
            .SendAsync(
                "OrderStatusChanged",
                notification,
                cancellationToken);

        logger.LogInformation(
            "Persisted {IsNewEvent} and sent order {OrderId} status {Status} at {UpdatedAt}.",
            isNewEvent,
            statusEvent.OrderId,
            statusEvent.Status,
            statusEvent.UpdatedAt);
    }
}
