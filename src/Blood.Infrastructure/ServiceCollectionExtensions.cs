using Blood.Infrastructure.Kafka;
using Blood.Infrastructure.Redis;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using StackExchange.Redis;

namespace Blood.Infrastructure;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddBloodInfrastructure(
        this IServiceCollection services,
        IConfiguration configuration,
        bool includeKafkaProducer = true)
    {
        var pgConn = configuration.GetConnectionString("Postgres")
            ?? throw new InvalidOperationException("ConnectionStrings:Postgres is required.");
        var redisConn = configuration.GetConnectionString("Redis")
            ?? throw new InvalidOperationException("ConnectionStrings:Redis is required.");

        services.AddSingleton(_ => NpgsqlDataSource.Create(pgConn));

        services.AddSingleton<IConnectionMultiplexer>(_ =>
        {
            var options = ConfigurationOptions.Parse(redisConn);
            options.AbortOnConnectFail = false;
            return ConnectionMultiplexer.Connect(options);
        });

        services.AddSingleton<RedisCacheService>();

        if (includeKafkaProducer)
        {
            var kafkaBootstrap = configuration["Kafka:BootstrapServers"]
                ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");

            services.AddSingleton<IKafkaProducer>(sp =>
                new KafkaProducerService(kafkaBootstrap, sp.GetRequiredService<ILogger<KafkaProducerService>>()));
        }

        return services;
    }
}
