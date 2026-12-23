using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using Order.Api.Contracts;
using Order.Api.Hubs;
using Order.Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Order.Api.Services;

public sealed class OrderStatusConsumer(
    IConfiguration configuration,
    InMemoryOrderStore orderStore,
    IHubContext<OrderHub> hubContext,
    ILogger<OrderStatusConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var connectionFactory = new ConnectionFactory
        {
            HostName = configuration["RabbitMq:HostName"] ?? "localhost",
            Port = configuration.GetValue("RabbitMq:Port", 5672),
            UserName = configuration["RabbitMq:UserName"] ?? "guest",
            Password = configuration["RabbitMq:Password"] ?? "guest",
            VirtualHost = configuration["RabbitMq:VirtualHost"] ?? "/"
        };

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConsumeStatusUpdatesAsync(connectionFactory, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogError(
                    exception,
                    "Order status consumer could not connect to RabbitMQ; retrying in 5 seconds.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task ConsumeStatusUpdatesAsync(
        ConnectionFactory connectionFactory,
        CancellationToken stoppingToken)
    {
        await using var connection =
            await connectionFactory.CreateConnectionAsync(stoppingToken);
        await using var channel = await connection.CreateChannelAsync(
            cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: MessagingNames.OrderStatusUpdatesQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);
        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 10,
            global: false,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            var body = eventArgs.Body.ToArray();
            OrderStatusUpdateMessage? update;
            try
            {
                update = JsonSerializer.Deserialize<OrderStatusUpdateMessage>(
                    Encoding.UTF8.GetString(body));
                if (update is null ||
                    update.OrderId == Guid.Empty ||
                    update.Status is not ("Preparing" or "Ready" or "Cancelled"))
                {
                    throw new JsonException("The order status message is invalid.");
                }
            }
            catch (JsonException exception)
            {
                logger.LogError(
                    exception,
                    "Discarding malformed order status message {MessageId}.",
                    eventArgs.BasicProperties.MessageId);
                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken: stoppingToken);
                return;
            }

            try
            {
                var existingOrder = orderStore.GetOrderById(update.OrderId);
                if (existingOrder is null)
                {
                    logger.LogWarning(
                        "Ignoring status update for unknown order {OrderId}.",
                        update.OrderId);
                    await channel.BasicAckAsync(
                        eventArgs.DeliveryTag,
                        multiple: false,
                        cancellationToken: stoppingToken);
                    return;
                }

                var isDuplicate = string.Equals(
                    existingOrder.Status,
                    update.Status,
                    StringComparison.Ordinal);
                var isValidTransition = existingOrder.Status switch
                {
                    "Pending" => update.Status is "Preparing" or "Cancelled",
                    "Preparing" => update.Status is "Ready" or "Cancelled",
                    _ => false
                };

                if (!isDuplicate && !isValidTransition)
                {
                    logger.LogWarning(
                        "Ignoring invalid order status transition {CurrentStatus} -> {NewStatus} for {OrderId}.",
                        existingOrder.Status,
                        update.Status,
                        update.OrderId);
                    await channel.BasicAckAsync(
                        eventArgs.DeliveryTag,
                        multiple: false,
                        cancellationToken: stoppingToken);
                    return;
                }

                var updatedOrder = isDuplicate
                    ? existingOrder
                    : orderStore.UpdateOrderStatus(
                        update.OrderId,
                        update.Status,
                        update.UpdatedAt);

                if (updatedOrder is null)
                {
                    logger.LogWarning(
                        "Order {OrderId} disappeared while applying a status update.",
                        update.OrderId);
                    await channel.BasicAckAsync(
                        eventArgs.DeliveryTag,
                        multiple: false,
                        cancellationToken: stoppingToken);
                    return;
                }

                var notification = new OrderStatusMessage(
                    updatedOrder.Id,
                    updatedOrder.Status,
                    updatedOrder.UpdatedAt);
                await hubContext.Clients
                    .Group(OrderGroups.ForOrder(update.OrderId))
                    .SendAsync(
                        "OrderStatusChanged",
                        notification,
                        stoppingToken);

                await channel.BasicAckAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    cancellationToken: stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                logger.LogError(
                    exception,
                    "Failed to apply status update for order {OrderId}; requeueing it.",
                    update.OrderId);
                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: true,
                    cancellationToken: stoppingToken);
            }
        };

        await channel.BasicConsumeAsync(
            queue: MessagingNames.OrderStatusUpdatesQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
    }
}
