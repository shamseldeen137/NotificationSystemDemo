using MediatR;
using NotificationSystemDemo.Shared.Contracts.Orders;

namespace NotificationSystemDemo.OrderService.Application.Orders.Commands.CreateOrderWithCap;

public sealed record CreateOrderWithCapCommand(
    string CustomerName,
    string ProductName,
    int Quantity,
    decimal UnitPrice) : IRequest<OrderResponse>;
