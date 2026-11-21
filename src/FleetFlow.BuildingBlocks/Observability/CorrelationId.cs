using System.Diagnostics;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace FleetFlow.BuildingBlocks.Observability;

public static class CorrelationId
{
    public const string HeaderName = "X-Correlation-Id";
    private const string BaggageKey = "correlation.id";

    /// <summary>The correlation id of the current request or message, carried as W3C baggage across services.</summary>
    public static string? Current => Activity.Current?.GetBaggageItem(BaggageKey);

    internal static void Set(string value)
    {
        Activity.Current?.SetBaggage(BaggageKey, value);
        Activity.Current?.SetTag(BaggageKey, value);
    }
}

/// <summary>
/// Reads X-Correlation-Id (or creates one), stores it on the activity so it flows to downstream
/// HTTP calls and messages, adds it to every log line through a scope, and echoes it back.
/// </summary>
public sealed partial class CorrelationIdMiddleware(RequestDelegate next, ILogger<CorrelationIdMiddleware> logger)
{
    public async Task InvokeAsync(HttpContext context)
    {
        var id = context.Request.Headers[CorrelationId.HeaderName].FirstOrDefault();
        if (string.IsNullOrWhiteSpace(id) || id.Length > 64)
        {
            id = CorrelationId.Current ?? Guid.NewGuid().ToString("N");
        }

        CorrelationId.Set(id);
        context.Response.Headers[CorrelationId.HeaderName] = id;

        using (logger.BeginScope(new Dictionary<string, object> { ["CorrelationId"] = id }))
        {
            await next(context);
        }
    }
}
