using System.Text;
using System.Text.Json;
using Order.Contracts;
using RabbitMQ.Client;

namespace Notification.Api;

public sealed class RabbitMqOrderEventPublisher(
    IConfiguration configuration)
{
    private readonly ConnectionFactory _connectionFactory = new()
    {
        HostName = configuration["RabbitMq:HostName"] ?? "localhost",
        Port = configuration.GetValue("RabbitMq:Port", 5672),
        UserName = configuration["RabbitMq:UserName"] ?? "guest",
        Password = configuration["RabbitMq:Password"] ?? "guest",
        VirtualHost = configuration["RabbitMq:VirtualHost"] ?? "/"
    };

    public async Task PublishDirectNotificationEventAsync(
        OrderStatusChangedEvent statusEvent,
        CancellationToken cancellationToken)
    {
        await using var connection =
            await _connectionFactory.CreateConnectionAsync(cancellationToken);
        await using var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true),
            cancellationToken);

        await channel.ExchangeDeclareAsync(
            exchange: MessagingNames.OrderEventsExchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);

        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(statusEvent));
        var properties = new BasicProperties
        {
            ContentType = "application/json",
            MessageId = statusEvent.EventId.ToString(),
            Type = $"{nameof(OrderStatusChangedEvent)}.NotificationSent",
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
}
