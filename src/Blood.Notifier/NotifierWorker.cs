using System.Text.Json;
using Blood.Infrastructure;
using Blood.Infrastructure.Events;
using Blood.Infrastructure.Kafka;

namespace Blood.Notifier;

public sealed class NotifierWorker : BackgroundService
{
    private readonly IKafkaProducer _kafka;
    private readonly DonorNotificationChannel _channel;
    private readonly CircuitBreakerService _breaker;
    private readonly IConfiguration _config;
    private readonly ILogger<NotifierWorker> _logger;

    private const string ChannelName = "sms";

    public NotifierWorker(
        IKafkaProducer kafka,
        DonorNotificationChannel channel,
        CircuitBreakerService breaker,
        IConfiguration config,
        ILogger<NotifierWorker> logger)
    {
        _kafka = kafka;
        _channel = channel;
        _breaker = breaker;
        _config = config;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var bootstrap = _config["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");
        var maxAttempts = _config.GetValue("Notifier:MaxAttempts", 3);

        using var consumer = KafkaConsumerFactory.Create(bootstrap, "blood-notifier");
        consumer.Subscribe([KafkaTopics.NotificationsDonor, KafkaTopics.NotificationsDonorRetry]);
        _logger.LogInformation("Notifier subscribed.");

        await Task.Yield();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
                if (result is null) continue;

                var evt = JsonSerializer.Deserialize<NotificationDonorEvent>(
                    result.Message.Value, KafkaTopics.JsonOptions);

                if (evt is not null)
                {
                    await ProcessAsync(evt, maxAttempts, stoppingToken);
                }

                consumer.Commit(result);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in Notifier; retrying in 2s.");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }

        consumer.Close();
    }

    private async Task ProcessAsync(NotificationDonorEvent evt, int maxAttempts, CancellationToken ct)
    {
        // Check circuit breaker
        if (await _breaker.IsOpenAsync(ChannelName))
        {
            _logger.LogWarning("Circuit breaker open for '{Channel}'; routing to retry topic.", ChannelName);
            await PublishRetryOrDlqAsync(evt, maxAttempts, ct);
            return;
        }

        try
        {
            await _channel.SendAsync(evt, ct);
            await _breaker.RecordSuccessAsync(ChannelName);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Notification delivery failed for donor {DonorId} (attempt {Attempt}).",
                evt.DonorId, evt.Attempt);
            await _breaker.RecordFailureAsync(ChannelName);
            await PublishRetryOrDlqAsync(evt, maxAttempts, ct);
        }
    }

    private async Task PublishRetryOrDlqAsync(NotificationDonorEvent evt, int maxAttempts, CancellationToken ct)
    {
        if (evt.Attempt < maxAttempts)
        {
            var retryEvt = evt with { Attempt = evt.Attempt + 1 };
            var payload = JsonSerializer.Serialize(retryEvt, KafkaTopics.JsonOptions);
            await _kafka.PublishAsync(KafkaTopics.NotificationsDonorRetry, evt.DonorId.ToString(), payload, ct);
            _logger.LogInformation("Queued retry attempt {Attempt} for donor {DonorId}.", retryEvt.Attempt, evt.DonorId);
        }
        else
        {
            var payload = JsonSerializer.Serialize(evt, KafkaTopics.JsonOptions);
            await _kafka.PublishAsync(KafkaTopics.NotificationsDonorDlq, evt.DonorId.ToString(), payload, ct);
            _logger.LogError("Donor {DonorId} notification exhausted {Max} attempts → DLQ.", evt.DonorId, maxAttempts);
        }
    }
}
