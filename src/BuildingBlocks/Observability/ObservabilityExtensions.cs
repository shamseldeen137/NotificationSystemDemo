namespace NotificationSystemDemo.BuildingBlocks.Observability;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Routing;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

/// <summary>
/// Extension methods for configuring observability features (tracing, metrics, health checks).
/// </summary>
public static class ObservabilityExtensions
{
    /// <summary>
    /// Configures OpenTelemetry tracing, metrics, and health checks.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configuration">The application configuration.</param>
    /// <param name="serviceName">The service name for tracing.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddObservability(
        this IServiceCollection services,
        IConfiguration configuration,
        string serviceName)
    {
        // Load observability options
        var options = new ObservabilityOptions { ServiceName = serviceName };
        configuration.GetSection("Observability").Bind(options);

        // Register options
        services.AddSingleton(options);

        // Configure tracing
        if (options.EnableTracing)
        {
            services.AddOpenTelemetry()
                .WithTracing(tracerProviderBuilder =>
                {
                    var resourceBuilder = ResourceBuilder.CreateDefault()
                        .AddService(
                            serviceName: options.ServiceName,
                            serviceVersion: options.ServiceVersion)
                        .AddAttributes(new Dictionary<string, object>
                        {
                            { "deployment.environment", "development" },
                            { "service.instance.id", Environment.MachineName }
                        });

                    tracerProviderBuilder
                        .SetResourceBuilder(resourceBuilder)
                        .AddAspNetCoreInstrumentation()
                        .AddHttpClientInstrumentation()
                        .AddEntityFrameworkCoreInstrumentation()
                        .AddSqlClientInstrumentation();

                    // Add console exporter for development
                    if (options.Console.Enabled)
                    {
                        tracerProviderBuilder.AddConsoleExporter();
                    }

                    // Add Jaeger exporter for production
                    if (options.Jaeger.Enabled)
                    {
                        tracerProviderBuilder.AddJaegerExporter(jaegerOptions =>
                        {
                            jaegerOptions.ExportProcessorType = ExportProcessorType.Batch;
                            jaegerOptions.Endpoint = new Uri(options.Jaeger.ExporterEndpoint);
                        });
                    }
                });
        }

        // Configure metrics
        if (options.EnableMetrics)
        {
            services.AddOpenTelemetry()
                .WithMetrics(meterProviderBuilder =>
                {
                    var resourceBuilder = ResourceBuilder.CreateDefault()
                        .AddService(
                            serviceName: options.ServiceName,
                            serviceVersion: options.ServiceVersion);

                    meterProviderBuilder
                        .SetResourceBuilder(resourceBuilder)
                        .AddRuntimeInstrumentation()
                        .AddProcessInstrumentation()
                        .AddHttpClientInstrumentation()
                        .AddAspNetCoreInstrumentation();

                    // Add console exporter for development
                    if (options.Console.Enabled)
                    {
                        meterProviderBuilder.AddConsoleExporter();
                    }
                });
        }

        // Configure health checks
        if (options.EnableHealthChecks)
        {
            services.AddHealthChecks()
                .AddCheck("self", () => HealthCheckResult.Healthy("Service is live"), tags: new[] { "live" });
        }

        return services;
    }

    /// <summary>
    /// Adds health checks for common dependencies.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configuration">The application configuration.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddDependencyHealthChecks(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        var healthChecks = services.AddHealthChecks();

        // Database health check
        var connectionString = configuration.GetConnectionString("DefaultConnection") 
            ?? configuration.GetConnectionString("NotificationConnection");
        
        if (!string.IsNullOrWhiteSpace(connectionString))
        {
            healthChecks.AddSqlServer(connectionString, name: "database", tags: new[] { "ready", "db" });
        }

        // Add liveness check
        healthChecks.AddCheck("ready", () => HealthCheckResult.Healthy("All dependencies are ready"), tags: new[] { "ready" });

        return services;
    }

    /// <summary>
    /// Uses correlation ID middleware for distributed tracing.
    /// </summary>
    /// <param name="app">The application builder.</param>
    /// <returns>The application builder for chaining.</returns>
    public static IApplicationBuilder UseCorrelationId(this IApplicationBuilder app)
    {
        var options = app.ApplicationServices.GetRequiredService<ObservabilityOptions>();
        return app.UseMiddleware<CorrelationIdMiddleware>(options);
    }

    /// <summary>
    /// Maps health check endpoints with different predicates.
    /// </summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    public static void MapHealthCheckEndpoints(this IEndpointRouteBuilder endpoints)
    {
        // Overall health check (both live and ready)
        endpoints.MapHealthChecks("/health",
            new Microsoft.AspNetCore.Diagnostics.HealthChecks.HealthCheckOptions
            {
                ResponseWriter = WriteHealthCheckResponse
            });

        // Readiness check (dependencies must be ready)
        endpoints.MapHealthChecks("/health/ready",
            new Microsoft.AspNetCore.Diagnostics.HealthChecks.HealthCheckOptions
            {
                Predicate = r => r.Tags.Contains("ready"),
                ResponseWriter = WriteHealthCheckResponse
            });

        // Liveness check (service must be alive)
        endpoints.MapHealthChecks("/health/live",
            new Microsoft.AspNetCore.Diagnostics.HealthChecks.HealthCheckOptions
            {
                Predicate = r => r.Tags.Contains("live"),
                ResponseWriter = WriteHealthCheckResponse
            });
    }

    /// <summary>
    /// Custom health check response writer.
    /// </summary>
    private static async Task WriteHealthCheckResponse(
        HttpContext context,
        HealthReport report)
    {
        context.Response.ContentType = "application/json";

        var response = new
        {
            status = report.Status.ToString(),
            timestamp = DateTime.UtcNow,
            checks = report.Entries.Select(e => new
            {
                name = e.Key,
                status = e.Value.Status.ToString(),
                duration = e.Value.Duration.TotalMilliseconds,
                description = e.Value.Description,
                exception = e.Value.Exception?.Message
            })
        };

        var statusCode = report.Status == HealthStatus.Healthy ? 200 : 503;
        context.Response.StatusCode = statusCode;

        await context.Response.WriteAsJsonAsync(response);
    }
}
