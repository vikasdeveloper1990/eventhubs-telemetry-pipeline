namespace Telemetry.Core;

/// <summary>Sends telemetry into the pipeline. Implemented by the Azure Event Hubs producer and the local file log.</summary>
public interface ITelemetryProducer
{
    Task SendAsync(TelemetryEvent telemetryEvent, CancellationToken cancellationToken = default);
    Task SendBatchAsync(IReadOnlyList<TelemetryEvent> batch, CancellationToken cancellationToken = default);
}

/// <summary>
/// One event as delivered to a consumer, with the transport metadata a real
/// stream processor needs: which partition it came from and its offset in it.
/// Offsets are per-partition; there is no global order.
/// </summary>
public sealed record ReceivedEvent(TelemetryEvent Event, string PartitionId, long Offset);

/// <summary>
/// A pull-based event source with explicit checkpointing. The handler is
/// invoked per event (in per-partition order); the source checkpoints progress
/// according to its own policy. This mirrors Event Hubs' EventProcessorClient
/// closely enough that the processing logic doesn't care which transport is
/// underneath.
/// </summary>
public interface ITelemetrySource
{
    string ConsumerGroup { get; }
    Task StartAsync(Func<ReceivedEvent, Task> handler, CancellationToken cancellationToken);
}

/// <summary>
/// Persists "how far have I read" per partition for a consumer group.
/// Checkpoints are the whole recovery story: on restart, reading resumes at
/// the last checkpoint — which is why delivery is at-least-once, and handlers
/// must tolerate seeing an event twice (see the README's honesty section).
/// </summary>
public interface ICheckpointStore
{
    Task<long> GetOffsetAsync(string consumerGroup, string partitionId, CancellationToken cancellationToken = default);
    Task SetOffsetAsync(string consumerGroup, string partitionId, long offset, CancellationToken cancellationToken = default);
}

/// <summary>Deterministic partition choice: FNV-1a hash of the partition key, modulo partition count.</summary>
public static class Partitioner
{
    public static int ChoosePartition(string partitionKey, int partitionCount)
    {
        // FNV-1a: tiny, fast, stable across processes and runs (unlike
        // string.GetHashCode, which is randomised per process in .NET).
        uint hash = 2166136261;
        foreach (var c in partitionKey)
        {
            hash ^= c;
            hash *= 16777619;
        }
        return (int)(hash % (uint)partitionCount);
    }
}
