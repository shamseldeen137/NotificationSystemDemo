using FluentValidation;

namespace NotificationSystemDemo.OrderService.Application.Orders.Commands.CreateOrderWithKafka;

public sealed class CreateOrderWithKafkaCommandValidator : AbstractValidator<CreateOrderWithKafkaCommand>
{
    public CreateOrderWithKafkaCommandValidator()
    {
        RuleFor(command => command.CustomerName)
            .NotEmpty()
            .MaximumLength(200);

        RuleFor(command => command.ProductName)
            .NotEmpty()
            .MaximumLength(200);

        RuleFor(command => command.Quantity)
            .GreaterThan(0);

        RuleFor(command => command.UnitPrice)
            .GreaterThan(0);
    }
}
