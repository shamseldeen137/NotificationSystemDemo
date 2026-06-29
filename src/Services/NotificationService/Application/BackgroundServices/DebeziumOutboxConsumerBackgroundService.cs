using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using NotificationSystemDemo.NotificationService.Application.Models;
using NotificationSystemDemo.NotificationService.Application.Options;
using NotificationSystemDemo.NotificationService.Domain.Entities;
using NotificationSystemDemo.NotificationService.Domain.Repositories;
using NotificationSystemDemo.Shared.Contracts.Events;

namespace NotificationSystemDemo.NotificationService.Application.BackgroundServices;

public sealed class DebeziumOutboxConsumerBackgroundService : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<DebeziumOutboxConsumerBackgroundService> _logger;
    private readonly DebeziumOptions _options;

    public DebeziumOutboxConsumerBackgroundService(
        IServiceScopeFactory scopeFactory,
        IOptions<DebeziumOptions> options,
        ILogger<DebeziumOutboxConsumerBackgroundService> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
        _options = options.Value;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = _options.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(_options.TopicName);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(stoppingToken);
                if (result is null || string.IsNullOrWhiteSpace(result.Message.Value))
                {
                    continue;
                }

                await HandleRecordAsync(consumer, result, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                _logger.LogError(ex, "Debezium consumer failed while reading a message.");
                await Task.Delay(TimeSpan.FromSeconds(3), stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Debezium consumer stopped unexpectedly.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }

        consumer.Close();
    }

    private async Task HandleRecordAsync(
        IConsumer<string, string> consumer,
        ConsumeResult<string, string> result,
        CancellationToken cancellationToken)
    {
        var outboxMessage = JsonSerializer.Deserialize<DebeziumOutboxMessage>(result.Message.Value, JsonOptions);
        if (outboxMessage is null)
        {
            throw new InvalidOperationException("Unable to deserialize Debezium outbox record.");
        }

        if (outboxMessage.Status != 0)
        {
            _logger.LogInformation(
                "Ignoring non-pending outbox record {OutboxMessageId} with status {Status}.",
                outboxMessage.Id,
                outboxMessage.Status);

            consumer.Commit(result);
            return;
        }

        var integrationEvent = JsonSerializer.Deserialize<OrderCreatedIntegrationEvent>(outboxMessage.Payload, JsonOptions);
        if (integrationEvent is null)
        {
            throw new InvalidOperationException("Unable to deserialize order-created payload from outbox record.");
        }

        using var scope = _scopeFactory.CreateScope();
        var notificationRepository = scope.ServiceProvider.GetRequiredService<INotificationRepository>();

        if (!await notificationRepository.ExistsBySourceEventIdAsync(outboxMessage.Id, cancellationToken))
        {
            var notification = Notification.Create(
                outboxMessage.Id,
                integrationEvent.OrderId,
                integrationEvent.CustomerName,
                integrationEvent.ProductName,
                integrationEvent.Quantity,
                integrationEvent.OccurredOnUtc);

            await notificationRepository.AddAsync(notification, cancellationToken);
            await notificationRepository.SaveChangesAsync(cancellationToken);
        }

        consumer.Commit(result);
        _logger.LogInformation(
            "Debezium outbox notification stored for order {OrderId} from record {OutboxMessageId}.",
            integrationEvent.OrderId,
            outboxMessage.Id);
    }
}
