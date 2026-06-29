using Microsoft.EntityFrameworkCore;
using NotificationSystemDemo.NotificationService.Domain.Entities;
using NotificationSystemDemo.NotificationService.Domain.Repositories;
using NotificationSystemDemo.NotificationService.Infrastructure.Persistence;

namespace NotificationSystemDemo.NotificationService.Infrastructure.Services;

public sealed class NotificationRepository : INotificationRepository
{
    private readonly NotificationDbContext _dbContext;

    public NotificationRepository(NotificationDbContext dbContext)
    {
        _dbContext = dbContext;
    }

    public Task<bool> ExistsBySourceEventIdAsync(Guid sourceEventId, CancellationToken cancellationToken)
    {
        return _dbContext.Notifications.AnyAsync(notification => notification.SourceEventId == sourceEventId, cancellationToken);
    }

    public Task AddAsync(Notification notification, CancellationToken cancellationToken)
    {
        return _dbContext.Notifications.AddAsync(notification, cancellationToken).AsTask();
    }

    public Task<int> SaveChangesAsync(CancellationToken cancellationToken)
    {
        return _dbContext.SaveChangesAsync(cancellationToken);
    }
}
