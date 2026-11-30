using Telemetry.Core;

namespace Telemetry.Processor;

/// <summary>
/// Host glue: builds the configured source (local file log or Azure Event
/// Hubs), feeds every event into the aggregator, logs anomalies as they are
/// raised, and prints window summaries as windows complete. The processing
/// logic is transport-agnostic — swapping Local ↔ Azure changes nothing here.
/// </summary>
public sealed class TelemetryProcessingService(IConfiguration configuration, ILogger<TelemetryProcessingService> logger)
    : BackgroundService
{
    private readonly WindowAggregator _aggregator = new();
    private readonly object _aggregatorLock = new();
    private long _eventsProcessed;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var source = BuildSource();
        logger.LogInformation("Processing telemetry via {Source} (consumer group '{Group}').",
            source.GetType().Name, source.ConsumerGroup);

        // Windows also need flushing when events stop arriving, so flush on a
        // timer as well as on each event.
        using var flushTimer = new PeriodicTimer(TimeSpan.FromSeconds(10));
        var flushTask = Task.Run(async () =>
        {
            while (await flushTimer.WaitForNextTickAsync(stoppingToken))
                FlushWindows();
        }, stoppingToken);

        await source.StartAsync(HandleEventAsync, stoppingToken);
        await flushTask;
    }

    private Task HandleEventAsync(ReceivedEvent received)
    {
        string? anomaly;
        lock (_aggregatorLock)
        {
            anomaly = _aggregator.Add(received.Event);
        }

        if (anomaly is not null)
            logger.LogWarning("ANOMALY: {Anomaly}", anomaly);

        if (Interlocked.Increment(ref _eventsProcessed) % 100 == 0)
            FlushWindows();

        return Task.CompletedTask;
    }

    private void FlushWindows()
    {
        List<WindowSummary> completed;
        lock (_aggregatorLock)
        {
            completed = _aggregator.FlushCompleted().ToList();
        }
        foreach (var window in completed)
        {
            logger.LogInformation(
                "Window {Device} {WindowStart:HH:mm}Z — {Count} readings, avg temp {AvgTemp:F1}°C, max {MaxTemp:F1}°C, avg vibration {AvgVib:F2} mm/s",
                window.DeviceId, window.WindowStart, window.ReadingCount,
                window.AverageTemperature, window.MaxTemperature, window.AverageVibration);
        }
    }

    private ITelemetrySource BuildSource()
    {
        var mode = configuration["Telemetry:Mode"] ?? "Local";
        var consumerGroup = configuration["EventHubs:ConsumerGroup"] ?? "aggregator";

        if (string.Equals(mode, "Azure", StringComparison.OrdinalIgnoreCase))
        {
            return new AzureTelemetrySource(
                configuration["EventHubs:ConnectionString"] ?? throw new InvalidOperationException("Set EventHubs:ConnectionString for Azure mode."),
                configuration["EventHubs:Name"] ?? "telemetry",
                consumerGroup,
                configuration["EventHubs:StorageConnectionString"] ?? throw new InvalidOperationException("Set EventHubs:StorageConnectionString for Azure mode."),
                configuration["EventHubs:StorageContainer"] ?? "telemetry-checkpoints");
        }

        var log = new LocalEventLog(configuration["Local:DataDirectory"] is { Length: > 0 } dir
            ? dir
            : LocalEventLog.DefaultDirectory);
        return new LocalTelemetrySource(log, new FileCheckpointStore(log), consumerGroup);
    }
}
