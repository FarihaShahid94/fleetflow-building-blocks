using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace FleetFlow.BuildingBlocks.Messaging;

public static class RabbitMqServiceCollectionExtensions
{
    /// <summary>
    /// Commands over RabbitMQ through MassTransit 8, with the same guarantees as the Kafka side:
    /// <list type="bullet">
    /// <item>Every consumer runs inside the EF Core outbox of <typeparamref name="TDbContext"/>: its database
    /// changes, the messages it sends and its inbox row commit in one transaction. A redelivered message
    /// is dropped by the inbox, so handlers run once per message id.</item>
    /// <item>Code outside a consumer (an API endpoint, a Kafka handler, a background job) sends through the
    /// bus outbox: messages are stored with that code's own SaveChanges and delivered afterwards.</item>
    /// <item>A failing message is retried in process (<see cref="RabbitMqOptions.RetryIntervals"/>), then moved
    /// to the "_error" queue, which is the dead-letter queue.</item>
    /// </list>
    /// Add the tables with <see cref="MassTransitModelBuilderExtensions.AddMassTransitOutbox"/>.
    /// Register consumers and sagas in <paramref name="configure"/>.
    /// </summary>
    public static IServiceCollection AddFleetFlowRabbitMq<TDbContext>(this IServiceCollection services,
        IConfiguration configuration, Action<IBusRegistrationConfigurator> configure)
        where TDbContext : DbContext
    {
        var options = configuration.GetSection(RabbitMqOptions.SectionName).Get<RabbitMqOptions>() ?? new RabbitMqOptions();
        services.Configure<RabbitMqOptions>(configuration.GetSection(RabbitMqOptions.SectionName));

        services.AddMassTransit(x =>
        {
            x.AddEntityFrameworkOutbox<TDbContext>(o =>
            {
                o.UsePostgres();
                o.UseBusOutbox();
                o.QueryDelay = options.OutboxQueryDelay;
                o.DuplicateDetectionWindow = options.DuplicateDetectionWindow;
            });

            // Applies to every receive endpoint, including ones configured by consumers and sagas.
            // Order matters: each retry runs a fresh outbox transaction.
            x.AddConfigureEndpointsCallback((context, _, endpoint) =>
            {
                endpoint.UseMessageRetry(r => r.Intervals([.. options.RetryIntervals]));
                endpoint.UseEntityFrameworkOutbox<TDbContext>(context);
            });

            configure(x);

            x.UsingRabbitMq((context, bus) =>
            {
                bus.Host(new Uri(options.ConnectionString));
                bus.ConfigureEndpoints(context);
            });
        });

        return services;
    }

    /// <summary>The address to send a command to, for a queue name from FleetFlow.Contracts.Queues.</summary>
    public static Uri QueueAddress(string queueName) => new($"queue:{queueName}");
}
