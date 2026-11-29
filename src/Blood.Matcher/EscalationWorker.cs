namespace Blood.Matcher;

public sealed class EscalationWorker : BackgroundService
{
    private readonly MatcherService _matcher;
    private readonly ILogger<EscalationWorker> _logger;

    public EscalationWorker(MatcherService matcher, ILogger<EscalationWorker> logger)
    {
        _matcher = matcher;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Blood.Matcher escalation worker started.");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await _matcher.EscalateStaleRequestsAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during request escalation check.");
            }

            await Task.Delay(TimeSpan.FromSeconds(15), stoppingToken);
        }
    }
}
