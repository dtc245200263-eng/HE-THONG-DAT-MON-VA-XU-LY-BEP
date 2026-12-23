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
            var message = new KitchenOrderMessage(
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

            var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));
            var properties = new BasicProperties
            {
                ContentType = "application/json",
                MessageId = order.Id.ToString(),
                Persistent = true,
                Priority = (byte)order.Priority
            };

            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: MessagingNames.KitchenOrdersQueue,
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
