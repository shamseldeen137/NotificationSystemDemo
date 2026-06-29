using MediatR;
using NotificationSystemDemo.Shared.Contracts.Orders;

namespace NotificationSystemDemo.OrderService.Application.Orders.Commands.CreateOrder;

public sealed record CreateOrderCommand(
    string CustomerName,
    string ProductName,
    int Quantity,
    decimal UnitPrice) : IRequest<OrderResponse>;
