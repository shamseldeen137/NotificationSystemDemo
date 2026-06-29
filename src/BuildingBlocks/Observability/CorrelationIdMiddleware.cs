namespace NotificationSystemDemo.BuildingBlocks.Observability;

using Microsoft.AspNetCore.Http;
using Serilog.Context;

/// <summary>
/// Middleware that manages correlation IDs for distributed tracing.
/// Extracts correlation ID from incoming request headers and adds it to outgoing responses.
/// </summary>
public class CorrelationIdMiddleware
{
    private readonly RequestDelegate _next;
    private readonly string _headerName;

    /// <summary>
    /// Initializes a new instance of the CorrelationIdMiddleware class.
    /// </summary>
    /// <param name="next">The next middleware in the pipeline.</param>
    /// <param name="options">The observability options containing the correlation ID header name.</param>
    public CorrelationIdMiddleware(RequestDelegate next, ObservabilityOptions options)
    {
        _next = next;
        _headerName = options.CorrelationIdHeader;
    }

    /// <summary>
    /// Invokes the middleware to process the HTTP request.
    /// </summary>
    /// <param name="context">The HTTP context.</param>
    public async Task InvokeAsync(HttpContext context)
    {
        // Extract correlation ID from request header or generate new one
        var correlationId = ExtractCorrelationId(context.Request.Headers) ?? Guid.NewGuid().ToString();

        // Add to log context for Serilog enrichment
        using (LogContext.PushProperty("CorrelationId", correlationId))
        {
            // Add to request items for access throughout the request pipeline
            context.Items["CorrelationId"] = correlationId;

            // Add to response headers
            context.Response.OnStarting(() =>
            {
                if (!context.Response.Headers.ContainsKey(_headerName))
                {
                    context.Response.Headers.Append(_headerName, correlationId);
                }
                return Task.CompletedTask;
            });

            await _next(context);
        }
    }

    /// <summary>
    /// Extracts the correlation ID from request headers.
    /// </summary>
    /// <param name="headers">The request headers.</param>
    /// <returns>The correlation ID if found, otherwise null.</returns>
    private string? ExtractCorrelationId(IHeaderDictionary headers)
    {
        // Try common header names
        if (headers.TryGetValue("X-Correlation-ID", out var correlationId))
            return correlationId.ToString();

        if (headers.TryGetValue("X-Request-ID", out var requestId))
            return requestId.ToString();

        if (headers.TryGetValue("Traceparent", out var traceparent))
            return traceparent.ToString();

        return null;
    }
}
