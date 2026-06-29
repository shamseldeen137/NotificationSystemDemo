using System.Text;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using NotificationSystemDemo.OrderService.Application.Options;
using NotificationSystemDemo.OrderService.Application.Resilience;
using NotificationSystemDemo.OrderService.Infrastructure.Outbox;
using NotificationSystemDemo.OrderService.Infrastructure.Persistence;
using Polly;
using RabbitMQ.Client;

namespace NotificationSystemDemo.OrderService.Application.BackgroundServices;

public sealed class OutboxPublisherBackgroundService : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<OutboxPublisherBackgroundService> _logger;
    private readonly ResiliencePipeline _pipeline;
    private readonly RabbitMqOptions _rabbitMqOptions;
    private readonly OutboxPublisherOptions _publisherOptions;

    public OutboxPublisherBackgroundService(
        IServiceScopeFactory scopeFactory,
        IOptions<RabbitMqOptions> rabbitMqOptions,
        IOptions<OutboxPublisherOptions> publisherOptions,
        ILogger<OutboxPublisherBackgroundService> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
        _pipeline = OrderPublisherResilience.Create(logger);
        _rabbitMqOptions = rabbitMqOptions.Value;
        _publisherOptions = publisherOptions.Value;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var factory = new ConnectionFactory
                {
                    HostName = _rabbitMqOptions.HostName,
                    Port = _rabbitMqOptions.Port,
                    VirtualHost = _rabbitMqOptions.VirtualHost,
                    UserName = _rabbitMqOptions.UserName,
                    Password = _rabbitMqOptions.Password
                };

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

                using var timer = new PeriodicTimer(TimeSpan.FromSeconds(Math.Max(1, _publisherOptions.PollingIntervalSeconds)));

                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        await PublishPendingMessagesAsync(channel, stoppingToken);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Failed to publish outbox messages.");
                    }

                    await timer.WaitForNextTickAsync(stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "RabbitMQ publisher stopped unexpectedly.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task PublishPendingMessagesAsync(IChannel channel, CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

        var pendingMessages = await dbContext.OutboxMessages
            .Where(message =>
                (message.Status == OutboxMessageStatus.Pending ||
                 (message.Status == OutboxMessageStatus.Failed && message.RetryCount < _publisherOptions.MaxRetryCount)))
            .OrderBy(message => message.OccurredOnUtc)
            .Take(Math.Max(1, _publisherOptions.BatchSize))
            .ToListAsync(cancellationToken);

        foreach (var message in pendingMessages)
        {
            await PublishMessageAsync(dbContext, channel, message, cancellationToken);
        }
    }

    private async Task PublishMessageAsync(
        OrderDbContext dbContext,
        IChannel channel,
        OutboxMessage message,
        CancellationToken cancellationToken)
    {
        try
        {
            await _pipeline.ExecuteAsync(
                async ct =>
                {
                    var body = Encoding.UTF8.GetBytes(message.Payload);
                    var properties = new BasicProperties
                    {
                        ContentType = "application/json",
                        Persistent = true,
                        Type = message.Type,
                        MessageId = message.Id.ToString()
                    };

                    await channel.BasicPublishAsync(
                        string.Empty,
                        _rabbitMqOptions.QueueName,
                        false,
                        properties,
                        body,
                        ct);

                    message.MarkProcessed(DateTime.UtcNow);
                    await dbContext.SaveChangesAsync(ct);
                },
                cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to publish outbox message {OutboxMessageId}.", message.Id);
            if (message.RetryCount + 1 >= _publisherOptions.MaxRetryCount)
            {
                message.MarkFailedFinal(ex.Message, DateTime.UtcNow);
            }
            else
            {
                message.MarkRetryAttempt(ex.Message, DateTime.UtcNow);
            }

            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }
}
