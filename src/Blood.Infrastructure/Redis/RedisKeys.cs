using Blood.Domain;

namespace Blood.Infrastructure.Redis;

public static class RedisKeys
{
    public static string Stock(Guid bankId, BloodGroup group) => $"stock:{bankId}:{group.ToCode()}";

    public static string Stock(Guid bankId, string groupCode) => $"stock:{bankId}:{groupCode}";

    public static string DonorsGeo(BloodGroup group) => $"donors:geo:{group.ToCode()}";

    public static string DonorsGeo(string groupCode) => $"donors:geo:{groupCode}";

    public static string DonorCooldown(Guid donorId) => $"donor:cooldown:{donorId}";

    public static string RequestLock(Guid requestId) => $"lock:request:{requestId}";

    public static string Idempotency(string eventId) => $"idem:{eventId}";

    public static string NotifierBreaker(string channel) => $"breaker:notifier:{channel}";
}
