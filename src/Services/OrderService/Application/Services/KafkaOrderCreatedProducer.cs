using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using NotificationSystemDemo.OrderService.Application.Options;
using NotificationSystemDemo.Shared.Contracts.Events;

namespace NotificationSystemDemo.OrderService.Application.Services;

public sealed class KafkaOrderCreatedProducer : IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IProducer<string, string> _producer;
    private readonly KafkaOptions _options;
    private readonly ILogger<KafkaOrderCreatedProducer> _logger;

    public KafkaOrderCreatedProducer(
        IOptions<KafkaOptions> options,
        ILogger<KafkaOrderCreatedProducer> logger)
    {
        _options = options.Value;
        _logger = logger;

        var config = new ProducerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            ClientId = _options.ClientId,
            Acks = Acks.All,
            EnableIdempotence = true
        };

        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task PublishOrderCreatedAsync(
        OrderCreatedIntegrationEvent integrationEvent,
        Guid messageId,
        CancellationToken cancellationToken)
    {
        var payload = JsonSerializer.Serialize(integrationEvent, JsonOptions);
        var message = new Message<string, string>
        {
            Key = integrationEvent.OrderId.ToString(),
            Value = payload,
            Headers = new Headers
            {
                { IntegrationEventHeaders.MessageId, System.Text.Encoding.UTF8.GetBytes(messageId.ToString()) }
            }
        };

        var delivery = await _producer.ProduceAsync(_options.TopicName, message, cancellationToken);
        _logger.LogInformation(
            "Kafka produced order-created event to {Topic} at {PartitionOffset}.",
            delivery.Topic,
            delivery.TopicPartitionOffset);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(10));
        _producer.Dispose();
    }
}
