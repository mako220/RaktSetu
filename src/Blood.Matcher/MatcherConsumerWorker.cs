using System.Text.Json;
using Blood.Infrastructure.Events;
using Blood.Infrastructure.Kafka;
using Blood.Infrastructure.Redis;

namespace Blood.Matcher;

public sealed class MatcherConsumerWorker : BackgroundService
{
    private readonly IConfiguration _config;
    private readonly MatcherService _matcher;
    private readonly RedisCacheService _cache;
    private readonly ILogger<MatcherConsumerWorker> _logger;

    public MatcherConsumerWorker(
        IConfiguration config,
        MatcherService matcher,
        RedisCacheService cache,
        ILogger<MatcherConsumerWorker> logger)
    {
        _config = config;
        _matcher = matcher;
        _cache = cache;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var bootstrap = _config["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");

        using var consumer = KafkaConsumerFactory.Create(bootstrap, "blood-matcher");
        consumer.Subscribe(KafkaTopics.RequestsCreated);
        _logger.LogInformation("Blood.Matcher consumer subscribed to {Topic}.", KafkaTopics.RequestsCreated);

        // Yield once so Host startup completes cleanly while polling Kafka.
        await Task.Yield();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
                if (result is null) continue;

                var evt = JsonSerializer.Deserialize<RequestCreatedEvent>(result.Message.Value, KafkaTopics.JsonOptions);
                if (evt is not null)
                {
                    var isNew = await _cache.TryMarkIdempotentAsync(evt.EventId.ToString(), TimeSpan.FromHours(24));
                    if (isNew)
                    {
                        await _matcher.MatchRequestAsync(evt.RequestId, stoppingToken);
                    }
                    else
                    {
                        _logger.LogDebug("Skipping duplicate event {EventId}.", evt.EventId);
                    }
                }

                consumer.Commit(result);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing {Topic} message; retrying in 2s.", KafkaTopics.RequestsCreated);
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }

        consumer.Close();
    }
}
