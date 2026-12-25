using System.Text;
using System.Text.Json;
using Order.Api.Contracts;
using Order.Contracts;
using RabbitMQ.Client;

namespace Order.Api.Services;

public sealed class RabbitMqOrderPublisher(IConfiguration configuration)
{
    private readonly ConnectionFactory _connectionFactory = new()
    {
        HostName = configuration["RabbitMq:HostName"] ?? "localhost",
        Port = configuration.GetValue("RabbitMq:Port", 5672),
        UserName = configuration["RabbitMq:UserName"] ?? "guest",
        Password = configuration["RabbitMq:Password"] ?? "guest",
        VirtualHost = configuration["RabbitMq:VirtualHost"] ?? "/"
    };

    public async Task PublishAsync(
        OrderResponse order,
        CancellationToken cancellationToken)
    {
        try
        {
            var message = new OrderReceivedEvent(
                Guid.NewGuid(),
                order.Id,
                order.CustomerName,
                order.MenuItemId,
                order.MenuItemName,
                order.Quantity,
                order.Priority,
                order.OrderedAt);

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

            await channel.QueueDeclareAsync(
                queue: MessagingNames.KitchenOrdersQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: new Dictionary<string, object?>
                {
                    ["x-max-priority"] = MessagingNames.MaximumPriority
                },
                cancellationToken: cancellationToken);

            await channel.QueueBindAsync(
                queue: MessagingNames.KitchenOrdersQueue,
                exchange: MessagingNames.OrderEventsExchange,
                routingKey: MessagingNames.OrderReceivedRoutingKey,
                cancellationToken: cancellationToken);
            await channel.QueueDeclareAsync(
                queue: MessagingNames.OrderStatusProjectionQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null,
                cancellationToken: cancellationToken);
            await channel.QueueBindAsync(
                queue: MessagingNames.OrderStatusProjectionQueue,
                exchange: MessagingNames.OrderEventsExchange,
                routingKey: MessagingNames.OrderStatusChangedRoutingKey,
                cancellationToken: cancellationToken);

            var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));
            var properties = new BasicProperties
            {
                ContentType = "application/json",
                MessageId = message.EventId.ToString(),
                Type = nameof(OrderReceivedEvent),
                Persistent = true,
                Priority = (byte)order.Priority
            };

            await channel.BasicPublishAsync(
                exchange: MessagingNames.OrderEventsExchange,
                routingKey: MessagingNames.OrderReceivedRoutingKey,
                mandatory: true,
                basicProperties: properties,
                body: body,
                cancellationToken: cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception exception)
        {
            throw new RabbitMqPublishException(
                $"Failed to publish kitchen job for order {order.Id}.",
                exception);
        }
    }
}

public sealed class RabbitMqPublishException(string message, Exception innerException)
    : Exception(message, innerException);
