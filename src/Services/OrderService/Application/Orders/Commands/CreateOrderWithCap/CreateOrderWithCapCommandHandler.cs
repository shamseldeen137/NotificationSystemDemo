using DotNetCore.CAP;
using DotNetCore.CAP.Messages;
using MediatR;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using NotificationSystemDemo.OrderService.Infrastructure.Persistence;
using NotificationSystemDemo.Shared.Contracts.Events;
using NotificationSystemDemo.Shared.Contracts.Orders;

namespace NotificationSystemDemo.OrderService.Application.Orders.Commands.CreateOrderWithCap;

public sealed class CreateOrderWithCapCommandHandler : IRequestHandler<CreateOrderWithCapCommand, OrderResponse>
{
    private readonly OrderDbContext _dbContext;
    private readonly ICapPublisher _capPublisher;

    public CreateOrderWithCapCommandHandler(
        OrderDbContext dbContext,
        ICapPublisher capPublisher)
    {
        _dbContext = dbContext;
        _capPublisher = capPublisher;
    }

    public async Task<OrderResponse> Handle(CreateOrderWithCapCommand request, CancellationToken cancellationToken)
    {
        using var transaction = _dbContext.Database.BeginTransaction(_capPublisher, autoCommit: true);

        var order = Domain.Entities.Order.Create(
            request.CustomerName,
            request.ProductName,
            request.Quantity,
            request.UnitPrice);

        await _dbContext.Orders.AddAsync(order, cancellationToken);

        var sourceEventId = Guid.NewGuid();
        var integrationEvent = new OrderCreatedIntegrationEvent(
            order.Id,
            order.CustomerName,
            order.ProductName,
            order.Quantity,
            order.UnitPrice,
            order.TotalAmount,
            order.CreatedAtUtc);

        var headers = new Dictionary<string, string?>
        {
            [Headers.MessageId] = sourceEventId.ToString()
        };

        await _capPublisher.PublishAsync(
            IntegrationEventTopics.CapOrderCreated,
            integrationEvent,
            headers,
            cancellationToken);

        await _dbContext.SaveChangesAsync(cancellationToken);

        return new OrderResponse(
            order.Id,
            order.CustomerName,
            order.ProductName,
            order.Quantity,
            order.UnitPrice,
            order.TotalAmount,
            order.CreatedAtUtc);
    }
}
