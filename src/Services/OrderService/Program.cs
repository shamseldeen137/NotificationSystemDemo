using FluentValidation;
using Confluent.Kafka;
using DotNetCore.CAP;
using MediatR;
using Microsoft.EntityFrameworkCore;
using NotificationSystemDemo.BuildingBlocks.Observability;
using NotificationSystemDemo.OrderService.Application.BackgroundServices;
using NotificationSystemDemo.OrderService.Application.Behaviors;
using NotificationSystemDemo.OrderService.Application.Options;
using NotificationSystemDemo.OrderService.Application.Services;
using NotificationSystemDemo.OrderService.Domain.Repositories;
using NotificationSystemDemo.OrderService.Infrastructure.Persistence;
using NotificationSystemDemo.Shared.Contracts.Events;
using Serilog;

var builder = WebApplication.CreateBuilder(args);

builder.Host.UseSerilog((context, services, loggerConfiguration) =>
{
    loggerConfiguration
        .ReadFrom.Configuration(context.Configuration)
        .ReadFrom.Services(services)
        .Enrich.FromLogContext()
        .Enrich.WithProperty("ServiceName", "notification-system-demo.order-service");
});

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddDbContext<OrderDbContext>(options =>
{
    var connectionString = builder.Configuration.GetConnectionString("DefaultConnection");
    options.UseSqlServer(connectionString, sqlOptions => sqlOptions.EnableRetryOnFailure());
});

builder.Services.Configure<RabbitMqOptions>(
    builder.Configuration.GetSection("RabbitMq"));

builder.Services.Configure<OutboxPublisherOptions>(
    builder.Configuration.GetSection("OutboxPublisher"));

builder.Services.Configure<KafkaOptions>(
    builder.Configuration.GetSection("Kafka"));

builder.Services.Configure<CdcConsumerOptions>(
    builder.Configuration.GetSection("CdcConsumer"));

builder.Services.AddCap(options =>
{
    var connectionString = builder.Configuration.GetConnectionString("DefaultConnection");
    var rabbitMqOptions = builder.Configuration.GetSection("RabbitMq").Get<RabbitMqOptions>();

    if (!string.IsNullOrWhiteSpace(connectionString))
    {
        options.UseSqlServer(connectionString);
    }

    if (!string.IsNullOrWhiteSpace(rabbitMqOptions?.HostName))
    {
        options.UseRabbitMQ(rabbitMqOptions.HostName);
    }
});

// Add observability features
builder.Services.AddObservability(builder.Configuration, "notification-system-demo.order-service");
builder.Services.AddDependencyHealthChecks(builder.Configuration);

builder.Services.AddScoped<IOrderRepository, OrderRepository>();
builder.Services.AddSingleton<KafkaOrderCreatedProducer>();
builder.Services.AddSingleton<CdcBatchProcessor>();
builder.Services.AddMediatR(configuration =>
{
    configuration.RegisterServicesFromAssembly(typeof(Program).Assembly);
});
builder.Services.AddValidatorsFromAssemblyContaining<Program>();
builder.Services.AddTransient(typeof(IPipelineBehavior<,>), typeof(ValidationBehavior<,>));
builder.Services.AddHostedService<OrderDatabaseCdcInitializerBackgroundService>();
builder.Services.AddHostedService<OutboxPublisherBackgroundService>();
builder.Services.AddHostedService<OrdersCdcConsumerBackgroundService>();

// Register optimized CDC consumer (optional, can be switched via configuration)
// builder.Services.AddHostedService<OrdersCdcConsumerOptimizedBackgroundService>();

var app = builder.Build();

app.UseSerilogRequestLogging();

// Add correlation ID middleware
app.UseCorrelationId();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapControllers();

// Map health check endpoints
app.MapHealthCheckEndpoints();

app.Run();

