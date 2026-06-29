using Confluent.Kafka;
using System.Text.Json;
using NotificationSystemDemo.OrderService.Infrastructure.Persistence;
using NotificationSystemDemo.OrderService.Application.Options;

namespace NotificationSystemDemo.OrderService.Application.BackgroundServices;

public sealed class OrdersCdcConsumerBackgroundService : BackgroundService
{
    private readonly ILogger<OrdersCdcConsumerBackgroundService> _logger;
    private readonly IConfiguration _configuration;
    private IConsumer<string, string>? _consumer;

    public OrdersCdcConsumerBackgroundService(
        ILogger<OrdersCdcConsumerBackgroundService> logger,
        IConfiguration configuration)
    {
        _logger = logger;
        _configuration = configuration;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            var kafkaOptions = _configuration.GetSection("Kafka").Get<KafkaOptions>();
            if (kafkaOptions?.BootstrapServers is null)
            {
                _logger.LogWarning("Kafka bootstrap servers not configured. CDC consumer will not start.");
                return;
            }

            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = kafkaOptions.BootstrapServers,
                GroupId = "notification-system-demo-orders-cdc-consumer",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = true,
                SessionTimeoutMs = 6000,
                AllowAutoCreateTopics = false
            };

            _consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
            _consumer.Subscribe("notification-system-demo.orders.cdc.dbo.Orders");

            _logger.LogInformation("Orders CDC consumer started, subscribing to Orders changes topic.");

            await ConsumeAsync(stoppingToken);
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Orders CDC consumer cancelled.");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Fatal error in Orders CDC consumer.");
            throw;
        }
        finally
        {
            _consumer?.Dispose();
        }
    }

    private async Task ConsumeAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = _consumer!.Consume(stoppingToken);

                    if (consumeResult?.Message?.Value is null)
                    {
                        continue;
                    }

                    await HandleCdcChangeAsync(consumeResult.Message.Value, stoppingToken);
                }
                catch (ConsumeException ex)
                {
                    _logger.LogWarning(ex, "Consume error: {Error}", ex.Error.Reason);
                }
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Orders CDC consumer consumption cancelled.");
        }
    }

    private async Task HandleCdcChangeAsync(string messageValue, CancellationToken stoppingToken)
    {
        try
        {
            using var jsonDoc = JsonDocument.Parse(messageValue);
            var root = jsonDoc.RootElement;

            // Extract operation type from the CDC message
            var operationType = root.TryGetProperty("op", out var opElement) 
                ? opElement.GetString() 
                : "unknown";

            // Extract the order data
            var orderId = root.TryGetProperty("Id", out var idElement) 
                ? idElement.GetString() 
                : "unknown";

            _logger.LogInformation(
                "CDC Change detected - Operation: {Operation}, OrderId: {OrderId}, Message: {@Message}",
                operationType,
                orderId,
                messageValue);

            // Parse the full order data
            if (root.TryGetProperty("CustomerName", out var customerElement) &&
                root.TryGetProperty("ProductName", out var productElement))
            {
                var customerName = customerElement.GetString();
                var productName = productElement.GetString();

                _logger.LogInformation(
                    "Order change captured - ID: {OrderId}, Customer: {Customer}, Product: {Product}, Operation: {Operation}",
                    orderId,
                    customerName,
                    productName,
                    operationType);
            }

            // Here you can implement custom logic to handle the CDC changes
            // For example: trigger notifications, update caches, synchronize replicas, etc.
            await Task.CompletedTask;
        }
        catch (JsonException ex)
        {
            _logger.LogError(ex, "Failed to parse CDC change message: {Message}", messageValue);
        }
    }
}
