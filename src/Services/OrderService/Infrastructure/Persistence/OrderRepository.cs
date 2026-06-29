using Microsoft.EntityFrameworkCore;
using NotificationSystemDemo.OrderService.Domain.Entities;
using NotificationSystemDemo.OrderService.Domain.Repositories;
using NotificationSystemDemo.OrderService.Infrastructure.Outbox;

namespace NotificationSystemDemo.OrderService.Infrastructure.Persistence;

public sealed class OrderRepository : IOrderRepository
{
    private readonly OrderDbContext _dbContext;

    public OrderRepository(OrderDbContext dbContext)
    {
        _dbContext = dbContext;
    }

    public Task AddAsync(Order order, CancellationToken cancellationToken)
    {
        return _dbContext.Orders.AddAsync(order, cancellationToken).AsTask();
    }

    public Task AddOutboxMessageAsync(OutboxMessage outboxMessage, CancellationToken cancellationToken)
    {
        return _dbContext.OutboxMessages.AddAsync(outboxMessage, cancellationToken).AsTask();
    }

    public Task<Order?> GetByIdAsync(Guid id, CancellationToken cancellationToken)
    {
        return _dbContext.Orders.FirstOrDefaultAsync(order => order.Id == id, cancellationToken);
    }

    public Task<int> SaveChangesAsync(CancellationToken cancellationToken)
    {
        return _dbContext.SaveChangesAsync(cancellationToken);
    }
}
