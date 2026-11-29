using StackExchange.Redis;

namespace Blood.Infrastructure.Redis;

public sealed class RedisDistributedLock : IAsyncDisposable
{
    private const string ReleaseLua =
        "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end";

    private readonly IDatabase _db;
    private readonly string _key;
    private readonly string _token;
    private bool _released;

    private RedisDistributedLock(IDatabase db, string key, string token)
    {
        _db = db;
        _key = key;
        _token = token;
    }

    public static async Task<RedisDistributedLock?> TryAcquireAsync(
        IConnectionMultiplexer redis,
        string key,
        TimeSpan ttl)
    {
        var db = redis.GetDatabase();
        var token = Guid.NewGuid().ToString("N");
        var acquired = await db.StringSetAsync(key, token, ttl, When.NotExists);
        return acquired ? new RedisDistributedLock(db, key, token) : null;
    }

    public async ValueTask DisposeAsync()
    {
        if (_released) return;
        _released = true;

        try
        {
            await _db.ScriptEvaluateAsync(ReleaseLua, new RedisKey[] { _key }, new RedisValue[] { _token });
        }
        catch
        {
            // Lock will expire via TTL if Redis is momentarily unreachable.
        }
    }
}
