using MediatR;
using NotificationSystemDemo.OrderService.Application.Services;
using NotificationSystemDemo.OrderService.Domain.Entities;
using NotificationSystemDemo.OrderService.Domain.Repositories;
using NotificationSystemDemo.Shared.Contracts.Events;
using NotificationSystemDemo.Shared.Contracts.Orders;

namespace NotificationSystemDemo.OrderService.Application.Orders.Commands.CreateOrderWithKafka;

public sealed class CreateOrderWithKafkaCommandHandler : IRequestHandler<CreateOrderWithKafkaCommand, OrderResponse>
{
    private readonly IOrderRepository _orderRepository;
    private readonly KafkaOrderCreatedProducer _producer;

    public CreateOrderWithKafkaCommandHandler(
        IOrderRepository orderRepository,
        KafkaOrderCreatedProducer producer)
    {
        _orderRepository = orderRepository;
        _producer = producer;
    }

    public async Task<OrderResponse> Handle(CreateOrderWithKafkaCommand request, CancellationToken cancellationToken)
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

        await _orderRepository.AddAsync(order, cancellationToken);
        await _orderRepository.SaveChangesAsync(cancellationToken);

        await _producer.PublishOrderCreatedAsync(integrationEvent, order.Id, cancellationToken);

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
