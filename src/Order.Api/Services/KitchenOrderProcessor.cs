using System.Threading.Channels;
using Grpc.Core;
using Microsoft.AspNetCore.SignalR;
using Order.Api.Contracts;
using Order.Api.Hubs;
using Order.Kitchen.Grpc;

namespace Order.Api.Services;

public sealed class KitchenOrderProcessor : BackgroundService
{
    private readonly Channel<PrepareOrderRequest> _orders =
        Channel.CreateUnbounded<PrepareOrderRequest>();

    private readonly KitchenService.KitchenServiceClient _kitchenClient;
    private readonly InMemoryOrderStore _orderStore;
    private readonly IHubContext<OrderHub> _hubContext;
    private readonly ILogger<KitchenOrderProcessor> _logger;

    public KitchenOrderProcessor(
        KitchenService.KitchenServiceClient kitchenClient,
        InMemoryOrderStore orderStore,
        IHubContext<OrderHub> hubContext,
        ILogger<KitchenOrderProcessor> logger)
    {
        _kitchenClient = kitchenClient;
        _orderStore = orderStore;
        _hubContext = hubContext;
        _logger = logger;
    }

    public bool TryEnqueue(OrderResponse order) =>
        _orders.Writer.TryWrite(new PrepareOrderRequest
        {
            OrderId = order.Id.ToString(),
            CustomerName = order.CustomerName,
            MenuItemId = order.MenuItemId,
            MenuItemName = order.MenuItemName,
            Quantity = order.Quantity
        });

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var order in _orders.Reader.ReadAllAsync(stoppingToken))
        {
            await ProcessOrderAsync(order, stoppingToken);
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _orders.Writer.TryComplete();
        await base.StopAsync(cancellationToken);
    }

    private async Task ProcessOrderAsync(
        PrepareOrderRequest order,
        CancellationToken stoppingToken)
    {
        try
        {
            using var call = _kitchenClient.PrepareOrder(
                order,
                deadline: DateTime.UtcNow.AddMinutes(1),
                cancellationToken: stoppingToken);

            var receivedReady = false;
            await foreach (var update in call.ResponseStream.ReadAllAsync(stoppingToken))
            {
                if (!Guid.TryParse(update.OrderId, out var orderId) ||
                    !string.Equals(update.OrderId, order.OrderId, StringComparison.Ordinal))
                {
                    throw new InvalidDataException(
                        $"Kitchen gRPC returned an invalid order ID for {order.OrderId}.");
                }

                if (update.Status is not ("Preparing" or "Ready"))
                {
                    throw new InvalidDataException(
                        $"Kitchen gRPC returned unsupported status '{update.Status}'.");
                }

                DateTimeOffset updatedAt;
                try
                {
                    updatedAt = DateTimeOffset.FromUnixTimeMilliseconds(
                        update.UpdatedAtUnixMilliseconds);
                }
                catch (ArgumentOutOfRangeException exception)
                {
                    throw new InvalidDataException(
                        $"Kitchen gRPC returned an invalid update time for {order.OrderId}.",
                        exception);
                }

                await UpdateAndNotifyAsync(
                    orderId,
                    update.Status,
                    updatedAt,
                    stoppingToken);
                receivedReady |= update.Status == "Ready";
            }

            if (!receivedReady)
            {
                _logger.LogError(
                    "Kitchen gRPC stream ended before order {OrderId} reached Ready.",
                    order.OrderId);
                await UpdateAndNotifyAsync(
                    Guid.Parse(order.OrderId),
                    "Cancelled",
                    null,
                    stoppingToken);
            }
        }
        catch (RpcException exception) when (
            exception.StatusCode == StatusCode.Cancelled &&
            stoppingToken.IsCancellationRequested)
        {
            _logger.LogInformation(
                "Kitchen processing for order {OrderId} was cancelled during API shutdown.",
                order.OrderId);
        }
        catch (RpcException exception)
        {
            _logger.LogError(
                exception,
                "Kitchen gRPC failed for order {OrderId}; marking it Cancelled.",
                order.OrderId);
            await UpdateAndNotifyAsync(
                Guid.Parse(order.OrderId),
                "Cancelled",
                null,
                stoppingToken);
        }
        catch (InvalidDataException exception)
        {
            _logger.LogError(
                exception,
                "Kitchen gRPC returned invalid data for order {OrderId}; marking it Cancelled.",
                order.OrderId);
            await UpdateAndNotifyAsync(
                Guid.Parse(order.OrderId),
                "Cancelled",
                null,
                stoppingToken);
        }
    }

    private async Task UpdateAndNotifyAsync(
        Guid orderId,
        string status,
        DateTimeOffset? updatedAt,
        CancellationToken cancellationToken)
    {
        var updatedOrder = _orderStore.UpdateOrderStatus(orderId, status, updatedAt);
        if (updatedOrder is null)
        {
            _logger.LogWarning(
                "Cannot update status for missing order {OrderId}.",
                orderId);
            return;
        }

        var message = new OrderStatusMessage(
            updatedOrder.Id,
            updatedOrder.Status,
            updatedOrder.UpdatedAt);

        await _hubContext.Clients
            .Group(OrderGroups.ForOrder(orderId))
            .SendAsync("OrderStatusChanged", message, cancellationToken);
    }
}
