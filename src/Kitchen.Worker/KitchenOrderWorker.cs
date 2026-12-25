using System.Text;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text.Json;
using Order.Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Kitchen.Worker;

public sealed class KitchenOrderWorker(
    IConfiguration configuration,
    IHttpClientFactory httpClientFactory,
    ILogger<KitchenOrderWorker> logger) : BackgroundService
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
        var statusDeliveryMode = configuration["StatusDelivery:Mode"] ?? "RabbitMqTopic";
        if (statusDeliveryMode is not ("RabbitMqTopic" or "NotificationApiRest"))
        {
            throw new InvalidOperationException(
                $"Unsupported status delivery mode '{statusDeliveryMode}'.");
        }

        var notificationHttpClient = httpClientFactory.CreateClient();
        notificationHttpClient.BaseAddress = new Uri(
            configuration["NotificationApi:BaseUrl"] ?? "http://localhost:5300/");

        await using var connection =
            await connectionFactory.CreateConnectionAsync(stoppingToken);
        await using var consumerChannel = await connection.CreateChannelAsync(
            cancellationToken: stoppingToken);
        await using var statusPublisherChannel = await connection.CreateChannelAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true),
            stoppingToken);

        await statusPublisherChannel.ExchangeDeclareAsync(
            exchange: MessagingNames.OrderEventsExchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);
        await consumerChannel.QueueDeclareAsync(
            queue: MessagingNames.KitchenOrdersQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-max-priority"] = MessagingNames.MaximumPriority
            },
            cancellationToken: stoppingToken);
        await consumerChannel.QueueBindAsync(
            queue: MessagingNames.KitchenOrdersQueue,
            exchange: MessagingNames.OrderEventsExchange,
            routingKey: MessagingNames.OrderReceivedRoutingKey,
            cancellationToken: stoppingToken);
        await consumerChannel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(consumerChannel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            var body = eventArgs.Body.ToArray();
            OrderReceivedEvent? order;
            try
            {
                order = JsonSerializer.Deserialize<OrderReceivedEvent>(
                    Encoding.UTF8.GetString(body));
                Validate(order);
            }
            catch (Exception exception) when (
                exception is JsonException or InvalidDataException)
            {
                logger.LogError(
                    exception,
                    "Rejecting malformed kitchen job {MessageId}.",
                    eventArgs.BasicProperties.MessageId);
                await consumerChannel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken: stoppingToken);
                return;
            }

            try
            {
                logger.LogInformation(
                    "Received order {OrderId} with priority {Priority}; preparing {MenuItem} x{Quantity} for {Customer}.",
                    order!.OrderId,
                    order.Priority,
                    order.MenuItemName,
                    order.Quantity,
                    order.CustomerName);

                await PublishStatusAsync(
                    statusPublisherChannel,
                    order.OrderId,
                    "Preparing",
                    statusDeliveryMode,
                    notificationHttpClient,
                    stoppingToken);
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
                await PublishStatusAsync(
                    statusPublisherChannel,
                    order.OrderId,
                    "Ready",
                    statusDeliveryMode,
                    notificationHttpClient,
                    stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                logger.LogError(
                    exception,
                    "Failed processing order {OrderId}; marking it Cancelled.",
                    order!.OrderId);
                try
                {
                    await PublishStatusAsync(
                        statusPublisherChannel,
                        order.OrderId,
                        "Cancelled",
                        statusDeliveryMode,
                        notificationHttpClient,
                        stoppingToken);
                }
                catch (Exception publishException)
                {
                    logger.LogError(
                        publishException,
                        "Could not publish Cancelled status for order {OrderId}; returning the job to the queue.",
                        order.OrderId);
                    await consumerChannel.BasicNackAsync(
                        eventArgs.DeliveryTag,
                        multiple: false,
                        requeue: true,
                        cancellationToken: stoppingToken);
                    return;
                }
            }

            await consumerChannel.BasicAckAsync(
                eventArgs.DeliveryTag,
                multiple: false,
                cancellationToken: stoppingToken);
            logger.LogInformation(
                "Finished processing order {OrderId}.",
                order!.OrderId);
        };

        await consumerChannel.BasicConsumeAsync(
            queue: MessagingNames.KitchenOrdersQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "Kitchen.Worker is consuming durable queue {Queue} with manual acknowledgements.",
            MessagingNames.KitchenOrdersQueue);
        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
    }

    private static void Validate(OrderReceivedEvent? order)
    {
        if (order is null ||
            order.EventId == Guid.Empty ||
            order.OrderId == Guid.Empty ||
            string.IsNullOrWhiteSpace(order.CustomerName) ||
            order.MenuItemId <= 0 ||
            string.IsNullOrWhiteSpace(order.MenuItemName) ||
            order.Quantity <= 0 ||
            order.Priority is < 0 or > MessagingNames.MaximumPriority)
        {
            throw new InvalidDataException("The kitchen order message is invalid.");
        }
    }

    private static async Task PublishStatusAsync(
        IChannel channel,
        Guid orderId,
        string status,
        string statusDeliveryMode,
        HttpClient notificationHttpClient,
        CancellationToken cancellationToken)
    {
        var update = new OrderStatusChangedEvent(
            CreateStatusEventId(orderId, status),
            orderId,
            status,
            DateTimeOffset.UtcNow);
        if (statusDeliveryMode == "NotificationApiRest")
        {
            using var response = await notificationHttpClient.PostAsJsonAsync(
                "/internal/order-status-events",
                update,
                cancellationToken);
            response.EnsureSuccessStatusCode();
            return;
        }

        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(update));
        var properties = new BasicProperties
        {
            ContentType = "application/json",
            MessageId = update.EventId.ToString(),
            Type = nameof(OrderStatusChangedEvent),
            Persistent = true
        };

        await channel.BasicPublishAsync(
            exchange: MessagingNames.OrderEventsExchange,
            routingKey: MessagingNames.OrderStatusChangedRoutingKey,
            mandatory: true,
            basicProperties: properties,
            body: body,
            cancellationToken: cancellationToken);
    }

    private static Guid CreateStatusEventId(Guid orderId, string status)
    {
        var eventIdentity = System.Text.Encoding.UTF8.GetBytes(
            $"{orderId:N}:{status}");
        var hash = SHA256.HashData(eventIdentity);
        return new Guid(hash.AsSpan(0, 16));
    }
}
