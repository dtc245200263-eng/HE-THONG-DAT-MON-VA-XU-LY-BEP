using System.Text;
using System.Text.Json;
using Order.Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Order.Api.Services;

public sealed class OrderStatusConsumer(
    IConfiguration configuration,
    InMemoryOrderStore orderStore,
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
                await ConsumeStatusEventsAsync(connectionFactory, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogError(
                    exception,
                    "Order status projection could not connect to RabbitMQ; retrying in 5 seconds.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task ConsumeStatusEventsAsync(
        ConnectionFactory connectionFactory,
        CancellationToken stoppingToken)
    {
        await using var connection =
            await connectionFactory.CreateConnectionAsync(stoppingToken);
        await using var channel = await connection.CreateChannelAsync(
            cancellationToken: stoppingToken);

        await channel.ExchangeDeclareAsync(
            exchange: MessagingNames.OrderEventsExchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);
        await channel.QueueDeclareAsync(
            queue: MessagingNames.OrderStatusProjectionQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);
        await channel.QueueBindAsync(
            queue: MessagingNames.OrderStatusProjectionQueue,
            exchange: MessagingNames.OrderEventsExchange,
            routingKey: MessagingNames.OrderStatusChangedRoutingKey,
            cancellationToken: stoppingToken);
        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            var body = eventArgs.Body.ToArray();
            OrderStatusChangedEvent? update;
            try
            {
                update = JsonSerializer.Deserialize<OrderStatusChangedEvent>(
                    Encoding.UTF8.GetString(body));
                if (update is null ||
                    update.EventId == Guid.Empty ||
                    update.OrderId == Guid.Empty ||
                    update.Status is not ("Preparing" or "Ready" or "Cancelled"))
                {
                    throw new JsonException("The order status event is invalid.");
                }
            }
            catch (JsonException exception)
            {
                logger.LogError(
                    exception,
                    "Rejecting malformed order status event {MessageId}.",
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
                        "Ignoring status event for unknown in-memory order {OrderId}.",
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

                if (!isDuplicate &&
                    orderStore.UpdateOrderStatus(
                        update.OrderId,
                        update.Status,
                        update.UpdatedAt) is null)
                {
                    throw new InvalidOperationException(
                        $"Order {update.OrderId} disappeared while applying its status event.");
                }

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
                    "Failed to apply status event for order {OrderId}; requeueing it.",
                    update.OrderId);
                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: true,
                    cancellationToken: stoppingToken);
            }
        };

        await channel.BasicConsumeAsync(
            queue: MessagingNames.OrderStatusProjectionQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "Order API is projecting events from {RoutingKey} using queue {Queue}.",
            MessagingNames.OrderStatusChangedRoutingKey,
            MessagingNames.OrderStatusProjectionQueue);
        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
    }
}
