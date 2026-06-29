using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using NotificationSystemDemo.NotificationService.Application.Options;
using NotificationSystemDemo.NotificationService.Application.Resilience;
using NotificationSystemDemo.NotificationService.Domain.Entities;
using NotificationSystemDemo.NotificationService.Domain.Repositories;
using NotificationSystemDemo.NotificationService.Infrastructure.Persistence;
using Polly;
using NotificationSystemDemo.Shared.Contracts.Events;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace NotificationSystemDemo.NotificationService.Application.BackgroundServices;

public sealed class RabbitMqNotificationsConsumerBackgroundService : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<RabbitMqNotificationsConsumerBackgroundService> _logger;
    private readonly ResiliencePipeline _pipeline;
    private readonly RabbitMqOptions _rabbitMqOptions;

    public RabbitMqNotificationsConsumerBackgroundService(
        IServiceScopeFactory scopeFactory,
        IOptions<RabbitMqOptions> rabbitMqOptions,
        ILogger<RabbitMqNotificationsConsumerBackgroundService> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
        _pipeline = NotificationConsumerResilience.Create(logger);
        _rabbitMqOptions = rabbitMqOptions.Value;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = _rabbitMqOptions.HostName,
            Port = _rabbitMqOptions.Port,
            VirtualHost = _rabbitMqOptions.VirtualHost,
            UserName = _rabbitMqOptions.UserName,
            Password = _rabbitMqOptions.Password
        };

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var connection = await factory.CreateConnectionAsync(stoppingToken);
                await using var channel = await connection.CreateChannelAsync(
                    new CreateChannelOptions(false, false, null, null),
                    stoppingToken);

                await channel.QueueDeclareAsync(
                    queue: _rabbitMqOptions.QueueName,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null,
                    noWait: false,
                    cancellationToken: stoppingToken);

                await channel.BasicQosAsync(0, 1, false, stoppingToken);

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ReceivedAsync += async (_, eventArgs) =>
                {
                    await HandleMessageAsync(channel, eventArgs, stoppingToken);
                };

                await channel.BasicConsumeAsync(
                    queue: _rabbitMqOptions.QueueName,
                    autoAck: false,
                    consumer: consumer,
                    cancellationToken: stoppingToken);

                var completionSource = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var registration = stoppingToken.Register(() => completionSource.TrySetResult());
                await completionSource.Task;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "RabbitMQ consumer stopped unexpectedly.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task HandleMessageAsync(IChannel channel, BasicDeliverEventArgs eventArgs, CancellationToken stoppingToken)
    {
        try
        {
            await _pipeline.ExecuteAsync(
                async ct =>
                {
                    var payload = Encoding.UTF8.GetString(eventArgs.Body.Span);
                    var integrationEvent = JsonSerializer.Deserialize<OrderCreatedIntegrationEvent>(payload, JsonOptions);
                    if (integrationEvent is null)
                    {
                        throw new InvalidOperationException("Unable to deserialize order-created event.");
                    }

                    if (!Guid.TryParse(eventArgs.BasicProperties?.MessageId, out var sourceEventId))
                    {
                        throw new InvalidOperationException("RabbitMQ message is missing a valid MessageId.");
                    }

                    using var scope = _scopeFactory.CreateScope();
                    var notificationRepository = scope.ServiceProvider.GetRequiredService<INotificationRepository>();

                    if (!await notificationRepository.ExistsBySourceEventIdAsync(sourceEventId, ct))
                    {
                        var notification = Notification.Create(
                            sourceEventId,
                            integrationEvent.OrderId,
                            integrationEvent.CustomerName,
                            integrationEvent.ProductName,
                            integrationEvent.Quantity,
                            integrationEvent.OccurredOnUtc);

                        await notificationRepository.AddAsync(notification, ct);
                        await notificationRepository.SaveChangesAsync(ct);
                    }

                    await channel.BasicAckAsync(eventArgs.DeliveryTag, false, ct);
                },
                stoppingToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to process rabbitmq message.");
            await channel.BasicNackAsync(eventArgs.DeliveryTag, false, true, stoppingToken);
        }
    }
}
