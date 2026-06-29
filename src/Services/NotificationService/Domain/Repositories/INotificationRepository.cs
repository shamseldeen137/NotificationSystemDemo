using NotificationSystemDemo.NotificationService.Domain.Entities;

namespace NotificationSystemDemo.NotificationService.Domain.Repositories;

public interface INotificationRepository
{
    Task<bool> ExistsBySourceEventIdAsync(Guid sourceEventId, CancellationToken cancellationToken);

    Task AddAsync(Notification notification, CancellationToken cancellationToken);

    Task<int> SaveChangesAsync(CancellationToken cancellationToken);
}
