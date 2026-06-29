using MediatR;
using NotificationSystemDemo.Shared.Contracts.Orders;

namespace NotificationSystemDemo.OrderService.Application.Orders.Commands.CreateOrderWithKafka;

public sealed record CreateOrderWithKafkaCommand(
    string CustomerName,
    string ProductName,
    int Quantity,
    decimal UnitPrice) : IRequest<OrderResponse>;
