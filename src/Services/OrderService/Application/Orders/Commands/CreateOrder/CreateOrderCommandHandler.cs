using MediatR;
using NotificationSystemDemo.OrderService.Domain.Entities;
using NotificationSystemDemo.OrderService.Domain.Repositories;
using NotificationSystemDemo.OrderService.Infrastructure.Outbox;
using NotificationSystemDemo.Shared.Contracts.Events;
using NotificationSystemDemo.Shared.Contracts.Orders;
using System.Text.Json;

namespace NotificationSystemDemo.OrderService.Application.Orders.Commands.CreateOrder;

public sealed class CreateOrderCommandHandler : IRequestHandler<CreateOrderCommand, OrderResponse>
{
    private readonly IOrderRepository _orderRepository;

    public CreateOrderCommandHandler(IOrderRepository orderRepository)
    {
        _orderRepository = orderRepository;
    }

    public async Task<OrderResponse> Handle(CreateOrderCommand request, CancellationToken cancellationToken)
    {
        var order = Order.Create(request.CustomerName, request.ProductName, request.Quantity, request.UnitPrice);
        var integrationEvent = new OrderCreatedIntegrationEvent(
            order.Id,
            order.CustomerName,
            order.ProductName,
            order.Quantity,
            order.UnitPrice,
            order.TotalAmount,
            order.CreatedAtUtc);
        var outboxMessage = OutboxMessage.Create(
            typeof(OrderCreatedIntegrationEvent).FullName ?? nameof(OrderCreatedIntegrationEvent),
            JsonSerializer.Serialize(integrationEvent),
            integrationEvent.OccurredOnUtc);

        await _orderRepository.AddAsync(order, cancellationToken);
        await _orderRepository.AddOutboxMessageAsync(outboxMessage, cancellationToken);
        await _orderRepository.SaveChangesAsync(cancellationToken);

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
