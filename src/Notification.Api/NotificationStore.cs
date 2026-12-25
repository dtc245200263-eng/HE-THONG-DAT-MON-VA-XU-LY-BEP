using System.Text.Json;
using Order.Contracts;

namespace Notification.Api;

public sealed record OrderNotification(
    Guid EventId,
    Guid OrderId,
    string Status,
    DateTimeOffset UpdatedAt);

public sealed class NotificationStore
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true
    };

    private readonly string _filePath;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private List<OrderNotification> _notifications = [];

    public NotificationStore(
        IConfiguration configuration,
        IWebHostEnvironment environment)
    {
        var configuredPath = configuration["Notifications:FilePath"];
        _filePath = string.IsNullOrWhiteSpace(configuredPath)
            ? Path.Combine(environment.ContentRootPath, "data", "order-notifications.json")
            : Path.GetFullPath(configuredPath, environment.ContentRootPath);
    }

    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            Directory.CreateDirectory(Path.GetDirectoryName(_filePath)!);
            if (!File.Exists(_filePath))
            {
                _notifications = [];
                return;
            }

            await using var stream = File.OpenRead(_filePath);
            _notifications =
                await JsonSerializer.DeserializeAsync<List<OrderNotification>>(
                    stream,
                    JsonOptions,
                    cancellationToken) ?? [];
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<bool> SaveAsync(
        OrderStatusChangedEvent statusEvent,
        CancellationToken cancellationToken)
    {
        var notification = new OrderNotification(
            statusEvent.EventId,
            statusEvent.OrderId,
            statusEvent.Status,
            statusEvent.UpdatedAt);

        await _gate.WaitAsync(cancellationToken);
        try
        {
            if (_notifications.Any(item => item.EventId == notification.EventId))
            {
                return false;
            }

            var updatedNotifications = new List<OrderNotification>(_notifications)
            {
                notification
            };
            var temporaryPath = $"{_filePath}.{Guid.NewGuid():N}.tmp";
            await using (var stream = new FileStream(
                             temporaryPath,
                             FileMode.CreateNew,
                             FileAccess.Write,
                             FileShare.None,
                             bufferSize: 4096,
                             useAsync: true))
            {
                await JsonSerializer.SerializeAsync(
                    stream,
                    updatedNotifications,
                    JsonOptions,
                    cancellationToken);
                await stream.FlushAsync(cancellationToken);
            }

            File.Move(temporaryPath, _filePath, overwrite: true);
            _notifications = updatedNotifications;
            return true;
        }
        finally
        {
            _gate.Release();
        }
    }

    public IReadOnlyList<OrderNotification> GetByOrder(Guid orderId)
    {
        _gate.Wait();
        try
        {
            return _notifications
                .Where(item => item.OrderId == orderId)
                .OrderBy(item => item.UpdatedAt)
                .ToArray();
        }
        finally
        {
            _gate.Release();
        }
    }
}
