namespace NotificationSystemDemo.BuildingBlocks.Observability;

/// <summary>
/// Configuration for OpenTelemetry, metrics, and tracing features.
/// </summary>
public class ObservabilityOptions
{
    /// <summary>
    /// Gets or sets the service name for distributed tracing.
    /// </summary>
    public string ServiceName { get; set; } = "notification-system-demo";

    /// <summary>
    /// Gets or sets the service version.
    /// </summary>
    public string ServiceVersion { get; set; } = "1.0.0";

    /// <summary>
    /// Gets or sets a value indicating whether tracing is enabled.
    /// </summary>
    public bool EnableTracing { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether metrics are enabled.
    /// </summary>
    public bool EnableMetrics { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether health checks are enabled.
    /// </summary>
    public bool EnableHealthChecks { get; set; } = true;

    /// <summary>
    /// Gets or sets the console exporter settings.
    /// </summary>
    public ConsoleExporterOptions Console { get; set; } = new();

    /// <summary>
    /// Gets or sets the Jaeger exporter settings.
    /// </summary>
    public JaegerExporterOptions Jaeger { get; set; } = new();

    /// <summary>
    /// Gets or sets the correlation ID header name.
    /// </summary>
    public string CorrelationIdHeader { get; set; } = "X-Correlation-ID";
}

/// <summary>
/// Console exporter configuration.
/// </summary>
public class ConsoleExporterOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether console export is enabled.
    /// </summary>
    public bool Enabled { get; set; } = true;
}

/// <summary>
/// Jaeger exporter configuration.
/// </summary>
public class JaegerExporterOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether Jaeger export is enabled.
    /// </summary>
    public bool Enabled { get; set; } = false;

    /// <summary>
    /// Gets or sets the Jaeger collector endpoint URL.
    /// </summary>
    public string ExporterEndpoint { get; set; } = "http://localhost:14268/api/traces";
}
