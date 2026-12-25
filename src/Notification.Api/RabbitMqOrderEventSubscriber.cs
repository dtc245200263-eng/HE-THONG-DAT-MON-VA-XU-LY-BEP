using System.Text;
using System.Text.Json;
using Order.Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Notification.Api;

public sealed class RabbitMqOrderEventSubscriber(
    IConfiguration configuration,
    OrderNotificationProcessor notificationProcessor,
    ILogger<RabbitMqOrderEventSubscriber> logger) : BackgroundService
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
                await ConsumeOrderEventsAsync(connectionFactory, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogError(
                    exception,
                    "Notification subscriber could not connect to RabbitMQ; retrying in 5 seconds.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task ConsumeOrderEventsAsync(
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
            queue: MessagingNames.NotificationQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);
        await channel.QueueBindAsync(
            queue: MessagingNames.NotificationQueue,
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
            OrderStatusChangedEvent? statusEvent;
            try
            {
                statusEvent = JsonSerializer.Deserialize<OrderStatusChangedEvent>(
                    Encoding.UTF8.GetString(eventArgs.Body.ToArray()));
                if (statusEvent is null ||
                    statusEvent.EventId == Guid.Empty ||
                    statusEvent.OrderId == Guid.Empty ||
                    statusEvent.Status is not ("Preparing" or "Ready" or "Cancelled"))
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

            if (string.Equals(
                    eventArgs.BasicProperties.Type,
                    $"{nameof(OrderStatusChangedEvent)}.NotificationSent",
                    StringComparison.Ordinal))
            {
                await channel.BasicAckAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    cancellationToken: stoppingToken);
                return;
            }

            try
            {
                await notificationProcessor.ProcessAsync(statusEvent, stoppingToken);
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
                    "Could not process order status event {EventId}; requeueing it.",
                    statusEvent.EventId);
                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: true,
                    cancellationToken: stoppingToken);
            }
        };

        await channel.BasicConsumeAsync(
            queue: MessagingNames.NotificationQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "Notification.Api is subscribed to topic {Exchange} with queue {Queue}.",
            MessagingNames.OrderEventsExchange,
            MessagingNames.NotificationQueue);
        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
    }
}
