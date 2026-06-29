using Microsoft.EntityFrameworkCore;
using NotificationSystemDemo.OrderService.Infrastructure.Persistence;

namespace NotificationSystemDemo.OrderService.Application.BackgroundServices;

public sealed class OrderDatabaseCdcInitializerBackgroundService : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<OrderDatabaseCdcInitializerBackgroundService> _logger;

    public OrderDatabaseCdcInitializerBackgroundService(
        IServiceScopeFactory scopeFactory,
        ILogger<OrderDatabaseCdcInitializerBackgroundService> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

        await dbContext.Database.EnsureCreatedAsync(stoppingToken);

        try
        {
            await dbContext.Database.ExecuteSqlRawAsync("""
IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()) = 0
BEGIN
    EXEC sys.sp_cdc_enable_db;
END
""", stoppingToken);

            // Enable CDC on OutboxMessages table
            await dbContext.Database.ExecuteSqlRawAsync("""
IF EXISTS (
    SELECT 1
    FROM sys.tables t
    INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
    WHERE s.name = N'dbo'
      AND t.name = N'OutboxMessages'
)
AND NOT EXISTS (
    SELECT 1
    FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID(N'dbo.OutboxMessages')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo',
        @source_name = N'OutboxMessages',
        @role_name = NULL,
        @supports_net_changes = 0;
END
""", stoppingToken);

            _logger.LogInformation("SQL Server CDC is enabled for the OutboxMessages table.");

            // Enable CDC on Orders table
            await dbContext.Database.ExecuteSqlRawAsync("""
IF EXISTS (
    SELECT 1
    FROM sys.tables t
    INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
    WHERE s.name = N'dbo'
      AND t.name = N'Orders'
)
AND NOT EXISTS (
    SELECT 1
    FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID(N'dbo.Orders')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo',
        @source_name = N'Orders',
        @role_name = NULL,
        @supports_net_changes = 1;
END
""", stoppingToken);

            _logger.LogInformation("SQL Server CDC is enabled for the Orders table.");
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "CDC initialization completed with warnings. Debezium will not stream until CDC is available.");
        }
    }
}
