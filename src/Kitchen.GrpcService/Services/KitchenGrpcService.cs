using Grpc.Core;
using Order.Kitchen.Grpc;

namespace Kitchen.GrpcService.Services;

public sealed class KitchenGrpcService : KitchenService.KitchenServiceBase
{
    public override async Task PrepareOrder(
        PrepareOrderRequest request,
        IServerStreamWriter<OrderStatusUpdate> responseStream,
        ServerCallContext context)
    {
        if (!Guid.TryParse(request.OrderId, out _))
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "Order ID must be a valid GUID."));
        }

        if (request.Quantity <= 0)
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "Order quantity must be greater than zero."));
        }

        await Task.Delay(TimeSpan.FromSeconds(1), context.CancellationToken);
        await responseStream.WriteAsync(CreateUpdate(request.OrderId, "Preparing"));

        await Task.Delay(TimeSpan.FromSeconds(2), context.CancellationToken);
        await responseStream.WriteAsync(CreateUpdate(request.OrderId, "Ready"));
    }

    private static OrderStatusUpdate CreateUpdate(string orderId, string status) =>
        new()
        {
            OrderId = orderId,
            Status = status,
            UpdatedAtUnixMilliseconds = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };
}
