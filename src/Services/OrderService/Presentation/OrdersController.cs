using MediatR;
using Microsoft.AspNetCore.Mvc;
using NotificationSystemDemo.OrderService.Application.Orders.Commands.CreateOrder;
using NotificationSystemDemo.Shared.Contracts.Orders;

namespace NotificationSystemDemo.OrderService.Presentation;

[ApiController]
[Route("api/orders")]
public sealed class OrdersController : ControllerBase
{
    private readonly IMediator _mediator;

    public OrdersController(IMediator mediator)
    {
        _mediator = mediator;
    }

    [HttpPost]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status201Created)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<ActionResult<OrderResponse>> Create([FromBody] CreateOrderRequest request, CancellationToken cancellationToken)
    {
        var command = new CreateOrderCommand(
            request.CustomerName,
            request.ProductName,
            request.Quantity,
            request.UnitPrice);

        var response = await _mediator.Send(command, cancellationToken);

        return Created($"/api/orders/{response.Id}", response);
    }
}
