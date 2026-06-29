using DotNetCore.CAP;
using DotNetCore.CAP.Messages;
using NotificationSystemDemo.NotificationService.Domain.Entities;
using NotificationSystemDemo.NotificationService.Domain.Repositories;
using NotificationSystemDemo.Shared.Contracts.Events;

namespace NotificationSystemDemo.NotificationService.Application.Consumers;

public sealed class CapOrderCreatedSubscriber : ICapSubscribe
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<CapOrderCreatedSubscriber> _logger;

    public CapOrderCreatedSubscriber(
        IServiceScopeFactory scopeFactory,
        ILogger<CapOrderCreatedSubscriber> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    [CapSubscribe(IntegrationEventTopics.CapOrderCreated)]
    public async Task HandleAsync(
        OrderCreatedIntegrationEvent integrationEvent,
        Message message,
        CancellationToken cancellationToken)
    {
        if (!Guid.TryParse(message.GetId(), out var sourceEventId))
        {
            throw new InvalidOperationException("CAP message is missing a valid MessageId.");
        }

        using var scope = _scopeFactory.CreateScope();
        var notificationRepository = scope.ServiceProvider.GetRequiredService<INotificationRepository>();

        if (await notificationRepository.ExistsBySourceEventIdAsync(sourceEventId, cancellationToken))
        {
            _logger.LogInformation(
                "Skipping duplicate CAP notification for message {MessageId}.",
                sourceEventId);
            return;
        }

        var notification = Notification.Create(
            sourceEventId,
            integrationEvent.OrderId,
            integrationEvent.CustomerName,
            integrationEvent.ProductName,
            integrationEvent.Quantity,
            integrationEvent.OccurredOnUtc);

        await notificationRepository.AddAsync(notification, cancellationToken);
        await notificationRepository.SaveChangesAsync(cancellationToken);

        _logger.LogInformation(
            "CAP notification stored for order {OrderId} with source message {MessageId}.",
            integrationEvent.OrderId,
            sourceEventId);
    }
}
