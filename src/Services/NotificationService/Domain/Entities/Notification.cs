namespace NotificationSystemDemo.NotificationService.Domain.Entities;

public sealed class Notification
{
    private Notification()
    {
    }

    public Guid Id { get; private set; }

    public Guid SourceEventId { get; private set; }

    public Guid OrderId { get; private set; }

    public string Title { get; private set; } = string.Empty;

    public string Message { get; private set; } = string.Empty;

    public string CustomerName { get; private set; } = string.Empty;

    public string ProductName { get; private set; } = string.Empty;

    public int Quantity { get; private set; }

    public DateTime CreatedAtUtc { get; private set; }

    public static Notification Create(
        Guid sourceEventId,
        Guid orderId,
        string customerName,
        string productName,
        int quantity,
        DateTime createdAtUtc)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(customerName);
        ArgumentException.ThrowIfNullOrWhiteSpace(productName);

        return new Notification
        {
            Id = Guid.NewGuid(),
            SourceEventId = sourceEventId,
            OrderId = orderId,
            Title = "Order Created",
            Message = $"Order {orderId} was created for {customerName}.",
            CustomerName = customerName.Trim(),
            ProductName = productName.Trim(),
            Quantity = quantity,
            CreatedAtUtc = createdAtUtc
        };
    }
}
