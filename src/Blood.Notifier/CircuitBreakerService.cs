using System.Text.Json;
using Blood.Infrastructure.Events;
using Blood.Infrastructure.Kafka;
using Blood.Infrastructure.Redis;
using StackExchange.Redis;

namespace Blood.Notifier;

/// <summary>
/// Tracks circuit-breaker state per notification channel in Redis.
/// States: Closed (normal) → Open (failing, back-off) → HalfOpen (probe).
/// </summary>
public sealed class CircuitBreakerService
{
    private readonly IConnectionMultiplexer _redis;
    private readonly ILogger<CircuitBreakerService> _logger;
    private const int FailureThreshold = 5;
    private static readonly TimeSpan OpenDuration = TimeSpan.FromMinutes(2);

    public CircuitBreakerService(IConnectionMultiplexer redis, ILogger<CircuitBreakerService> logger)
    {
        _redis = redis;
        _logger = logger;
    }

    private string StateKey(string channel) => RedisKeys.NotifierBreaker(channel) + ":state";
    private string FailuresKey(string channel) => RedisKeys.NotifierBreaker(channel) + ":failures";

    public async Task<bool> IsOpenAsync(string channel)
    {
        var db = _redis.GetDatabase();
        var state = await db.StringGetAsync(StateKey(channel));
        return state == "open";
    }

    public async Task RecordSuccessAsync(string channel)
    {
        var db = _redis.GetDatabase();
        await db.KeyDeleteAsync(StateKey(channel));
        await db.KeyDeleteAsync(FailuresKey(channel));
    }

    public async Task RecordFailureAsync(string channel)
    {
        var db = _redis.GetDatabase();
        var failures = await db.StringIncrementAsync(FailuresKey(channel));
        await db.KeyExpireAsync(FailuresKey(channel), TimeSpan.FromMinutes(5));

        if (failures >= FailureThreshold)
        {
            await db.StringSetAsync(StateKey(channel), "open", OpenDuration);
            _logger.LogWarning("Circuit breaker OPEN for channel '{Channel}' after {Failures} failures.", channel, failures);
        }
    }
}
