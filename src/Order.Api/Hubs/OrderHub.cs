using Microsoft.AspNetCore.SignalR;

namespace Order.Api.Hubs;

public sealed class OrderHub : Hub
{
    public Task WatchOrder(string orderId)
    {
        return Groups.AddToGroupAsync(
            Context.ConnectionId,
            OrderGroups.ForOrder(orderId));
    }
}

public static class OrderGroups
{
    public static string ForOrder(Guid orderId) => ForOrder(orderId.ToString());

    public static string ForOrder(string orderId) => $"order:{orderId}";
}
