using Notification.Api;
using Order.Contracts;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSignalR();
builder.Services.AddSingleton<NotificationStore>();
builder.Services.AddSingleton<OrderNotificationProcessor>();
builder.Services.AddSingleton<RabbitMqOrderEventPublisher>();
builder.Services.AddHostedService<RabbitMqOrderEventSubscriber>();

var app = builder.Build();
var notificationStore = app.Services.GetRequiredService<NotificationStore>();
await notificationStore.InitializeAsync();

app.MapGet("/", () => Results.Ok(new
{
    service = "Notification.Api",
    status = "running"
}));

app.MapGet(
    "/api/orders/{orderId:guid}/notifications",
    (Guid orderId, NotificationStore store) =>
        Results.Ok(store.GetByOrder(orderId)));

app.MapPost(
    "/internal/order-status-events",
    async (
        OrderStatusChangedEvent statusEvent,
        OrderNotificationProcessor processor,
        RabbitMqOrderEventPublisher publisher,
        ILogger<Program> logger,
        CancellationToken cancellationToken) =>
    {
        if (statusEvent.EventId == Guid.Empty ||
            statusEvent.OrderId == Guid.Empty ||
            statusEvent.Status is not ("Preparing" or "Ready" or "Cancelled"))
        {
            return Results.BadRequest(new
            {
                code = "INVALID_ORDER_STATUS_EVENT",
                message = "Order status event data is invalid."
            });
        }

        try
        {
            await processor.ProcessAsync(statusEvent, cancellationToken);
            await publisher.PublishDirectNotificationEventAsync(
                statusEvent,
                cancellationToken);
            return Results.Ok();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            logger.LogError(
                exception,
                "Could not process direct status event {EventId}.",
                statusEvent.EventId);
            return Results.Json(
                new
                {
                    code = "ORDER_STATUS_EVENT_PROCESSING_FAILED",
                    message = "The status event could not be processed."
                },
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    });

app.MapHub<OrderNotificationHub>("/hubs/orders");

app.Run();
