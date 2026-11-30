using System.Text.Json;

namespace Telemetry.Core;

/// <summary>
/// Local transport that stands in for Event Hubs when there is no Azure
/// account: one append-only JSONL file per partition in a shared directory.
///
/// It is deliberately faithful to the real thing's semantics:
///  - events are appended to exactly one partition, chosen by partition key;
///  - an event's offset is its line number in its partition file;
///  - consumers read per-partition, in order, from a checkpointed offset;
///  - two consumer groups progress completely independently.
///
/// What it does NOT reproduce: throughput limits, retention policies, and
/// multi-machine coordination. It's a teaching model of the concepts, and the
/// README says so.
/// </summary>
public sealed class LocalEventLog
{
    public const int DefaultPartitionCount = 4;

    public LocalEventLog(string directory, int partitionCount = DefaultPartitionCount)
    {
        Directory = directory;
        PartitionCount = partitionCount;
        System.IO.Directory.CreateDirectory(directory);
    }

    public string Directory { get; }
    public int PartitionCount { get; }

    public string PartitionPath(int partitionId) => Path.Combine(Directory, $"partition-{partitionId}.jsonl");

    /// <summary>The default shared location: both apps agree on it without configuration.</summary>
    public static string DefaultDirectory =>
        Path.Combine(Path.GetTempPath(), "telemetry-eventlog");
}

/// <summary>Appends events to the partition file chosen by the event's partition key.</summary>
public sealed class LocalTelemetryProducer(LocalEventLog log) : ITelemetryProducer
{
    private readonly SemaphoreSlim _writeLock = new(1, 1);

    public async Task SendAsync(TelemetryEvent telemetryEvent, CancellationToken cancellationToken = default) =>
        await SendBatchAsync([telemetryEvent], cancellationToken);

    public async Task SendBatchAsync(IReadOnlyList<TelemetryEvent> batch, CancellationToken cancellationToken = default)
    {
        // One lock for the whole log keeps line writes atomic at demo scale.
        // (The real Event Hubs needs no such lock — that's rather the point of it.)
        await _writeLock.WaitAsync(cancellationToken);
        try
        {
            foreach (var group in batch.GroupBy(e => Partitioner.ChoosePartition(e.PartitionKey, log.PartitionCount)))
            {
                var lines = group.Select(e => JsonSerializer.Serialize(e));
                await File.AppendAllLinesAsync(log.PartitionPath(group.Key), lines, cancellationToken);
            }
        }
        finally
        {
            _writeLock.Release();
        }
    }
}

/// <summary>File-backed checkpoint store: one JSON file per consumer group.</summary>
public sealed class FileCheckpointStore(LocalEventLog log) : ICheckpointStore
{
    private readonly SemaphoreSlim _lock = new(1, 1);

    private string PathFor(string consumerGroup) =>
        Path.Combine(log.Directory, $"checkpoints-{consumerGroup}.json");

    public async Task<long> GetOffsetAsync(string consumerGroup, string partitionId, CancellationToken cancellationToken = default)
    {
        var all = await ReadAllAsync(consumerGroup, cancellationToken);
        return all.TryGetValue(partitionId, out var offset) ? offset : -1; // -1 = nothing read yet
    }

    public async Task SetOffsetAsync(string consumerGroup, string partitionId, long offset, CancellationToken cancellationToken = default)
    {
        await _lock.WaitAsync(cancellationToken);
        try
        {
            var all = await ReadAllAsync(consumerGroup, cancellationToken);
            all[partitionId] = offset;
            await File.WriteAllTextAsync(PathFor(consumerGroup), JsonSerializer.Serialize(all), cancellationToken);
        }
        finally
        {
            _lock.Release();
        }
    }

    private async Task<Dictionary<string, long>> ReadAllAsync(string consumerGroup, CancellationToken cancellationToken)
    {
        var path = PathFor(consumerGroup);
        if (!File.Exists(path)) return new Dictionary<string, long>();
        var json = await File.ReadAllTextAsync(path, cancellationToken);
        return JsonSerializer.Deserialize<Dictionary<string, long>>(json) ?? new Dictionary<string, long>();
    }
}

/// <summary>
/// Polls the partition files and delivers events to the handler.
/// Demonstrates backpressure honestly: if the handler is slow, polling simply
/// delivers more slowly — the log (like Event Hubs) buffers everything.
/// </summary>
public sealed class LocalTelemetrySource(LocalEventLog log, ICheckpointStore checkpoints, string consumerGroup) : ITelemetrySource
{
    public string ConsumerGroup => consumerGroup;

    public async Task StartAsync(Func<ReceivedEvent, Task> handler, CancellationToken cancellationToken)
    {
        var nextOffsets = new Dictionary<int, long>();
        for (var p = 0; p < log.PartitionCount; p++)
            nextOffsets[p] = await checkpoints.GetOffsetAsync(consumerGroup, p.ToString(), cancellationToken) + 1;

        while (!cancellationToken.IsCancellationRequested)
        {
            var madeProgress = false;

            for (var p = 0; p < log.PartitionCount; p++)
            {
                var lines = await ReadLinesAsync(log.PartitionPath(p), cancellationToken);
                while (nextOffsets[p] < lines.Count)
                {
                    var offset = nextOffsets[p];
                    var telemetryEvent = JsonSerializer.Deserialize<TelemetryEvent>(lines[(int)offset]);
                    if (telemetryEvent is not null)
                        await handler(new ReceivedEvent(telemetryEvent, p.ToString(), offset));

                    nextOffsets[p]++;
                    madeProgress = true;

                    // Checkpoint after every event at demo scale. Production
                    // Event Hubs code checkpoints periodically (e.g. every N
                    // events or seconds) because each checkpoint is a storage
                    // write — and accepts re-reading a few events on restart.
                    await checkpoints.SetOffsetAsync(consumerGroup, p.ToString(), offset, cancellationToken);
                }
            }

            if (!madeProgress)
                await Task.Delay(500, cancellationToken); // idle poll interval
        }
    }

    private static async Task<IReadOnlyList<string>> ReadLinesAsync(string path, CancellationToken cancellationToken)
    {
        if (!File.Exists(path)) return [];
        // Read with FileShare.ReadWrite so a producer appending concurrently doesn't lock us out.
        await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        using var reader = new StreamReader(stream);
        var text = await reader.ReadToEndAsync(cancellationToken);
        return text.Split('\n', StringSplitOptions.RemoveEmptyEntries);
    }
}
