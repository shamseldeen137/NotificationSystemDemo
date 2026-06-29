using NotificationSystemDemo.OrderService.Domain.Entities;
using NotificationSystemDemo.OrderService.Infrastructure.Outbox;

namespace NotificationSystemDemo.OrderService.Domain.Repositories;

public interface IOrderRepository
{
    Task AddAsync(Order order, CancellationToken cancellationToken);

    Task AddOutboxMessageAsync(OutboxMessage outboxMessage, CancellationToken cancellationToken);

    Task<Order?> GetByIdAsync(Guid id, CancellationToken cancellationToken);

    Task<int> SaveChangesAsync(CancellationToken cancellationToken);
}
