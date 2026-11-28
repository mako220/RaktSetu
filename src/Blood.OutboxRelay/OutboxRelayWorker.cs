using Blood.Infrastructure.Kafka;
using Dapper;
using Npgsql;

namespace Blood.OutboxRelay;

public sealed class OutboxRelayWorker : BackgroundService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly IKafkaProducer _kafka;
    private readonly ILogger<OutboxRelayWorker> _logger;

    public OutboxRelayWorker(
        NpgsqlDataSource dataSource,
        IKafkaProducer kafka,
        ILogger<OutboxRelayWorker> logger)
    {
        _dataSource = dataSource;
        _kafka = kafka;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("OutboxRelay worker started.");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var published = await PublishBatchAsync(stoppingToken);
                if (published == 0)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(500), stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in OutboxRelay polling loop; retrying in 2s.");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }

    private async Task<int> PublishBatchAsync(CancellationToken cancellationToken)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(cancellationToken);

        var rows = (await conn.QueryAsync<OutboxRow>(
            """
            SELECT id AS Id, topic AS Topic, key AS Key, payload::text AS Payload
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at ASC
            LIMIT 50
            FOR UPDATE SKIP LOCKED
            """,
            transaction: tx)).ToList();

        if (rows.Count == 0)
        {
            await tx.CommitAsync(cancellationToken);
            return 0;
        }

        foreach (var row in rows)
        {
            await _kafka.PublishAsync(row.Topic, row.Key, row.Payload, cancellationToken);
            await conn.ExecuteAsync(
                "UPDATE outbox SET published_at = NOW() WHERE id = @Id",
                new { row.Id },
                tx);
        }

        await tx.CommitAsync(cancellationToken);
        _logger.LogInformation("Published {Count} outbox messages to Kafka.", rows.Count);
        return rows.Count;
    }

    private sealed record OutboxRow(Guid Id, string Topic, string Key, string Payload);
}
