using System.Text.Json;
using Blood.Api.Hubs;
using Blood.Infrastructure.Events;
using Blood.Infrastructure.Kafka;
using Microsoft.AspNetCore.SignalR;

namespace Blood.Api;

/// <summary>
/// Background worker that consumes Kafka alert/match events and pushes
/// them to all connected SignalR clients on the BloodHub.
/// </summary>
public sealed class DashboardBroadcastWorker : BackgroundService
{
    private readonly IHubContext<BloodHub> _hub;
    private readonly IConfiguration _config;
    private readonly ILogger<DashboardBroadcastWorker> _logger;

    public DashboardBroadcastWorker(
        IHubContext<BloodHub> hub,
        IConfiguration config,
        ILogger<DashboardBroadcastWorker> logger)
    {
        _hub = hub;
        _config = config;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var bootstrap = _config["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");

        using var consumer = KafkaConsumerFactory.Create(bootstrap, "blood-dashboard");
        consumer.Subscribe([
            KafkaTopics.RequestsMatched,
            KafkaTopics.RequestsFulfilled,
            KafkaTopics.AlertsShortage,
            KafkaTopics.AlertsExpiry
        ]);

        _logger.LogInformation("DashboardBroadcast subscribed to match and alert topics.");

        await Task.Yield();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(TimeSpan.FromMilliseconds(300));
                if (result is null) continue;

                var envelope = new
                {
                    topic = result.Topic,
                    key = result.Message.Key,
                    payload = JsonSerializer.Deserialize<JsonElement>(result.Message.Value, KafkaTopics.JsonOptions)
                };

                // Push to all connected dashboard clients
                await _hub.Clients.All.SendAsync("Event", envelope, stoppingToken);

                _logger.LogDebug("Broadcast event topic={Topic} key={Key}.", result.Topic, result.Message.Key);
                consumer.Commit(result);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "DashboardBroadcast error; retrying in 2s.");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }

        consumer.Close();
    }
}
