using Microsoft.EntityFrameworkCore;
using NotificationSystemDemo.NotificationService.Infrastructure.Persistence;

namespace NotificationSystemDemo.NotificationService.Application.BackgroundServices;

public sealed class NotificationDatabaseInitializerBackgroundService : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<NotificationDatabaseInitializerBackgroundService> _logger;

    public NotificationDatabaseInitializerBackgroundService(
        IServiceScopeFactory scopeFactory,
        ILogger<NotificationDatabaseInitializerBackgroundService> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<NotificationDbContext>();

        await dbContext.Database.EnsureCreatedAsync(stoppingToken);

        _logger.LogInformation("NotificationService database is initialized.");
    }
}
