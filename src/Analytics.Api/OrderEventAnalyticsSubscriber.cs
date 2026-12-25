using System.Text;
using System.Text.Json;
using Order.Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Analytics.Api;

public sealed class OrderEventAnalyticsSubscriber(
    IConfiguration configuration,
    ILogger<OrderEventAnalyticsSubscriber> logger) : BackgroundService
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
                await SubscribeAsync(connectionFactory, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogError(
                    exception,
                    "Analytics subscriber could not connect to RabbitMQ; retrying in 5 seconds.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task SubscribeAsync(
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
            queue: MessagingNames.AnalyticsQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);
        await channel.QueueBindAsync(
            queue: MessagingNames.AnalyticsQueue,
            exchange: MessagingNames.OrderEventsExchange,
            routingKey: MessagingNames.OrderReceivedRoutingKey,
            cancellationToken: stoppingToken);
        await channel.QueueBindAsync(
            queue: MessagingNames.AnalyticsQueue,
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
            try
            {
                var json = Encoding.UTF8.GetString(eventArgs.Body.ToArray());
                var routingKey = eventArgs.RoutingKey;
                Guid eventId;
                Guid orderId;
                DateTimeOffset occurredAt;

                if (routingKey == MessagingNames.OrderReceivedRoutingKey)
                {
                    var orderEvent = JsonSerializer.Deserialize<OrderReceivedEvent>(json);
                    if (orderEvent is null ||
                        orderEvent.EventId == Guid.Empty ||
                        orderEvent.OrderId == Guid.Empty)
                    {
                        throw new JsonException("The order received event is invalid.");
                    }

                    eventId = orderEvent.EventId;
                    orderId = orderEvent.OrderId;
                    occurredAt = orderEvent.OrderedAt;
                }
                else if (routingKey == MessagingNames.OrderStatusChangedRoutingKey)
                {
                    var statusEvent = JsonSerializer.Deserialize<OrderStatusChangedEvent>(json);
                    if (statusEvent is null ||
                        statusEvent.EventId == Guid.Empty ||
                        statusEvent.OrderId == Guid.Empty ||
                        statusEvent.Status is not ("Preparing" or "Ready" or "Cancelled"))
                    {
                        throw new JsonException("The order status event is invalid.");
                    }

                    eventId = statusEvent.EventId;
                    orderId = statusEvent.OrderId;
                    occurredAt = statusEvent.UpdatedAt;
                }
                else
                {
                    throw new JsonException(
                        $"Unsupported order event routing key '{routingKey}'.");
                }

                logger.LogInformation(
                    "Analytics received {RoutingKey} event {EventId} for order {OrderId} at {OccurredAt}.",
                    routingKey,
                    eventId,
                    orderId,
                    occurredAt);
                await channel.BasicAckAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    cancellationToken: stoppingToken);
            }
            catch (JsonException exception)
            {
                logger.LogError(
                    exception,
                    "Rejecting invalid analytics event {MessageId}.",
                    eventArgs.BasicProperties.MessageId);
                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: false,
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
                    "Could not log analytics event {MessageId}; requeueing it.",
                    eventArgs.BasicProperties.MessageId);
                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: true,
                    cancellationToken: stoppingToken);
            }
        };

        await channel.BasicConsumeAsync(
            queue: MessagingNames.AnalyticsQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "Analytics.Api is subscribed to {Exchange} for {ReceivedKey} and {StatusKey}.",
            MessagingNames.OrderEventsExchange,
            MessagingNames.OrderReceivedRoutingKey,
            MessagingNames.OrderStatusChangedRoutingKey);
        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
    }
}
