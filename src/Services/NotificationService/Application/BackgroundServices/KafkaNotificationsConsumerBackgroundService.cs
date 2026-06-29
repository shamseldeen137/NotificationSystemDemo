using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using NotificationSystemDemo.NotificationService.Application.Options;
using NotificationSystemDemo.NotificationService.Domain.Entities;
using NotificationSystemDemo.NotificationService.Domain.Repositories;
using NotificationSystemDemo.Shared.Contracts.Events;

namespace NotificationSystemDemo.NotificationService.Application.BackgroundServices;

public sealed class KafkaNotificationsConsumerBackgroundService : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<KafkaNotificationsConsumerBackgroundService> _logger;
    private readonly KafkaOptions _options;

    public KafkaNotificationsConsumerBackgroundService(
        IServiceScopeFactory scopeFactory,
        IOptions<KafkaOptions> options,
        ILogger<KafkaNotificationsConsumerBackgroundService> logger)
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
                if (result is null)
                {
                    continue;
                }

                await HandleMessageAsync(consumer, result, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                _logger.LogError(ex, "Kafka consumer failed while reading a message.");
                await Task.Delay(TimeSpan.FromSeconds(3), stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Kafka consumer stopped unexpectedly.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }

        consumer.Close();
    }

    private async Task HandleMessageAsync(
        IConsumer<string, string> consumer,
        ConsumeResult<string, string> result,
        CancellationToken cancellationToken)
    {
        var payload = result.Message.Value;
        var integrationEvent = JsonSerializer.Deserialize<OrderCreatedIntegrationEvent>(payload, JsonOptions);
        if (integrationEvent is null)
        {
            throw new InvalidOperationException("Unable to deserialize Kafka order-created event.");
        }

        var eventId = ReadMessageId(result.Message.Headers);

        using var scope = _scopeFactory.CreateScope();
        var notificationRepository = scope.ServiceProvider.GetRequiredService<INotificationRepository>();

        if (!await notificationRepository.ExistsBySourceEventIdAsync(eventId, cancellationToken))
        {
            var notification = Notification.Create(
                eventId,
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
            "Kafka notification stored for order {OrderId} from offset {Offset}.",
            integrationEvent.OrderId,
            result.TopicPartitionOffset);
    }

    private static Guid ReadMessageId(Headers? headers)
    {
        if (headers is null)
        {
            throw new InvalidOperationException("Kafka message is missing headers.");
        }

        var messageIdBytes = headers.GetLastBytes(IntegrationEventHeaders.MessageId);
        var messageId = Encoding.UTF8.GetString(messageIdBytes);

        if (!Guid.TryParse(messageId, out var eventId))
        {
            throw new InvalidOperationException("Kafka message is missing a valid event id header.");
        }

        return eventId;
    }
}
