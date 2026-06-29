using MediatR;
using Microsoft.AspNetCore.Mvc;
using NotificationSystemDemo.OrderService.Application.Orders.Commands.CreateOrderWithKafka;
using NotificationSystemDemo.Shared.Contracts.Orders;

namespace NotificationSystemDemo.OrderService.Presentation;

[ApiController]
[Route("api/kafka/orders")]
public sealed class KafkaOrdersController : ControllerBase
{
    private readonly ISender _sender;

    public KafkaOrdersController(ISender sender)
    {
        _sender = sender;
    }

    [HttpPost]
    [ProducesResponseType(typeof(OrderResponse), StatusCodes.Status200OK)]
    public async Task<ActionResult<OrderResponse>> CreateAsync(
        [FromBody] CreateOrderRequest request,
        CancellationToken cancellationToken)
    {
        var response = await _sender.Send(
            new CreateOrderWithKafkaCommand(
                request.CustomerName,
                request.ProductName,
                request.Quantity,
                request.UnitPrice),
            cancellationToken);

        return Ok(response);
    }
}
