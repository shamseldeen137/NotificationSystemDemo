using Confluent.Kafka;
using DotNetCore.CAP;
using Microsoft.EntityFrameworkCore;
using NotificationSystemDemo.BuildingBlocks.Observability;
using NotificationSystemDemo.NotificationService.Application.Consumers;
using NotificationSystemDemo.NotificationService.Application.BackgroundServices;
using NotificationSystemDemo.NotificationService.Application.Options;
using NotificationSystemDemo.NotificationService.Domain.Repositories;
using NotificationSystemDemo.NotificationService.Infrastructure.Persistence;
using NotificationSystemDemo.NotificationService.Infrastructure.Services;
using Serilog;

var builder = WebApplication.CreateBuilder(args);

builder.Host.UseSerilog((context, services, loggerConfiguration) =>
{
    loggerConfiguration
        .ReadFrom.Configuration(context.Configuration)
        .ReadFrom.Services(services)
        .Enrich.FromLogContext()
        .Enrich.WithProperty("ServiceName", "notification-system-demo.notification-service");
});

builder.Services.AddDbContext<NotificationDbContext>(options =>
{
    var connectionString = builder.Configuration.GetConnectionString("NotificationConnection");
    options.UseSqlServer(connectionString, sqlOptions => sqlOptions.EnableRetryOnFailure());
});

builder.Services.Configure<RabbitMqOptions>(
    builder.Configuration.GetSection("RabbitMq"));

builder.Services.Configure<KafkaOptions>(
    builder.Configuration.GetSection("Kafka"));

builder.Services.Configure<DebeziumOptions>(
    builder.Configuration.GetSection("Debezium"));

builder.Services.AddCap(options =>
{
    var connectionString = builder.Configuration.GetConnectionString("NotificationConnection");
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
builder.Services.AddObservability(builder.Configuration, "notification-system-demo.notification-service");
builder.Services.AddDependencyHealthChecks(builder.Configuration);

builder.Services.AddScoped<INotificationRepository, NotificationRepository>();
builder.Services.AddTransient<CapOrderCreatedSubscriber>();
builder.Services.AddHostedService<NotificationDatabaseInitializerBackgroundService>();
builder.Services.AddHostedService<RabbitMqNotificationsConsumerBackgroundService>();
builder.Services.AddHostedService<KafkaNotificationsConsumerBackgroundService>();
builder.Services.AddHostedService<DebeziumOutboxConsumerBackgroundService>();

var app = builder.Build();

app.UseSerilogRequestLogging();

// Add correlation ID middleware
app.UseCorrelationId();

// Map health check endpoints
app.MapHealthCheckEndpoints();

app.Run();
