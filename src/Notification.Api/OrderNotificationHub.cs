using Microsoft.AspNetCore.SignalR;

namespace Notification.Api;

public sealed class OrderNotificationHub : Hub
{
    public Task WatchOrder(string orderId)
    {
        if (!Guid.TryParse(orderId, out var parsedOrderId))
        {
            throw new HubException("Order ID must be a valid GUID.");
        }

        return Groups.AddToGroupAsync(
            Context.ConnectionId,
            OrderNotificationGroups.ForOrder(parsedOrderId));
    }
}

public static class OrderNotificationGroups
{
    public static string ForOrder(Guid orderId) => $"order:{orderId}";
}
