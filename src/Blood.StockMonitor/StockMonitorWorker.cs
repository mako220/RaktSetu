using System.Text.Json;
using Blood.Domain;
using Blood.Infrastructure;
using Blood.Infrastructure.Events;
using Blood.Infrastructure.Kafka;
using Blood.Infrastructure.Redis;
using Dapper;
using Npgsql;
using StackExchange.Redis;

namespace Blood.StockMonitor;

public sealed class StockMonitorWorker : BackgroundService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly RedisCacheService _cache;
    private readonly IKafkaProducer _kafka;
    private readonly IConnectionMultiplexer _redis;
    private readonly IConfiguration _config;
    private readonly ILogger<StockMonitorWorker> _logger;

    public StockMonitorWorker(
        NpgsqlDataSource dataSource,
        RedisCacheService cache,
        IKafkaProducer kafka,
        IConnectionMultiplexer redis,
        IConfiguration config,
        ILogger<StockMonitorWorker> logger)
    {
        _dataSource = dataSource;
        _cache = cache;
        _kafka = kafka;
        _redis = redis;
        _config = config;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var bootstrap = _config["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");
        var threshold = _config.GetValue("Stock:ShortageThreshold", 10);

        using var consumer = KafkaConsumerFactory.Create(bootstrap, "blood-stock-monitor");
        consumer.Subscribe([KafkaTopics.StockChanged, KafkaTopics.DonationsCompleted]);
        _logger.LogInformation("StockMonitor subscribed to {Topics}.", $"{KafkaTopics.StockChanged}, {KafkaTopics.DonationsCompleted}");

        await Task.Yield();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
                if (result is null) continue;

                if (result.Topic == KafkaTopics.StockChanged)
                {
                    var evt = JsonSerializer.Deserialize<StockChangedEvent>(result.Message.Value, KafkaTopics.JsonOptions);
                    if (evt is not null)
                    {
                        await CheckShortageAsync(evt.BankId, evt.BloodGroup, threshold, stoppingToken);
                    }
                }

                consumer.Commit(result);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in StockMonitor; retrying in 2s.");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }

        consumer.Close();
    }

    private async Task CheckShortageAsync(Guid bankId, string groupCode, int threshold, CancellationToken ct)
    {
        if (!BloodGroupExtensions.TryParseCode(groupCode, out var group)) return;

        var currentStock = await _cache.GetStockCountAsync(bankId, group);
        if (currentStock >= threshold) return;

        // Debounce: only alert once per 5 minutes per bank+group
        var debounceKey = $"shortage-alerted:{bankId}:{groupCode}";
        var db = _redis.GetDatabase();
        var alreadyAlerted = !await db.StringSetAsync(debounceKey, "1", TimeSpan.FromMinutes(5), When.NotExists);
        if (alreadyAlerted) return;

        var now = DateTimeOffset.UtcNow;
        var alertEvt = new AlertShortageEvent(Guid.NewGuid(), bankId, groupCode, currentStock, threshold, now);
        var payload = JsonSerializer.Serialize(alertEvt, KafkaTopics.JsonOptions);

        await _kafka.PublishAsync(KafkaTopics.AlertsShortage, bankId.ToString(), payload, ct);

        // Persist to audit_log
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await conn.ExecuteAsync(
            """
            INSERT INTO audit_log (id, entity, entity_id, action, actor, at, details)
            VALUES (@Id, 'blood_bank', @EntityId, 'shortage_alert', 'stock_monitor', @At, @Details::jsonb)
            """,
            new { Id = Guid.NewGuid(), EntityId = bankId, At = now, Details = payload });

        _logger.LogWarning(
            "Shortage alert fired: bank={BankId} group={Group} stock={Stock} threshold={Threshold}",
            bankId, groupCode, currentStock, threshold);
    }
}
