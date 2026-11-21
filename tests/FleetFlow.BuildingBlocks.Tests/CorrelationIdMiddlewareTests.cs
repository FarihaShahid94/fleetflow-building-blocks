using System.Diagnostics;
using FleetFlow.BuildingBlocks.Observability;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging.Abstractions;

namespace FleetFlow.BuildingBlocks.Tests;

public class CorrelationIdMiddlewareTests
{
    private static async Task<(HttpContext Context, string? SeenInsideRequest)> RunAsync(string? incoming)
    {
        using var activity = new Activity("test").Start();
        string? seen = null;
        var middleware = new CorrelationIdMiddleware(_ => { seen = CorrelationId.Current; return Task.CompletedTask; },
            NullLogger<CorrelationIdMiddleware>.Instance);
        var context = new DefaultHttpContext();
        if (incoming is not null)
        {
            context.Request.Headers[CorrelationId.HeaderName] = incoming;
        }

        await middleware.InvokeAsync(context);
        return (context, seen);
    }

    [Fact]
    public async Task Reuses_incoming_header_and_echoes_it()
    {
        var (context, seen) = await RunAsync("abc-123");

        context.Response.Headers[CorrelationId.HeaderName].ToString().ShouldBe("abc-123");
        seen.ShouldBe("abc-123");
    }

    [Fact]
    public async Task Creates_an_id_when_none_is_sent()
    {
        var (context, seen) = await RunAsync(null);

        var id = context.Response.Headers[CorrelationId.HeaderName].ToString();
        id.ShouldNotBeNullOrWhiteSpace();
        seen.ShouldBe(id);
    }

    [Fact]
    public async Task Replaces_an_oversized_incoming_id()
    {
        var (context, _) = await RunAsync(new string('a', 500));

        context.Response.Headers[CorrelationId.HeaderName].ToString().Length.ShouldBeLessThanOrEqualTo(64);
    }
}
