using System.Text.Json;
using Azure.Messaging.EventHubs;
using Azure.Storage.Blobs;
using Telemetry.Core;

namespace Telemetry.Processor;

/// <summary>
/// Azure Event Hubs source built on EventProcessorClient — the production
/// consumer. The framework handles partition ownership/rebalancing across
/// instances; Blob storage holds the checkpoints (offset + sequence number
/// per partition for THIS consumer group).
///
/// Checkpoint policy: every 50 events per partition callback. Checkpointing
/// every event would put a storage write on the hot path; checkpointing rarely
/// means more duplicates after a crash. 50 is the usual compromise — and the
/// duplicates are harmless here because window aggregation tolerates a few
/// re-read readings far better than it tolerates lost ones. (Exactly-once is
/// not on the menu; see the README.)
/// </summary>
public sealed class AzureTelemetrySource : ITelemetrySource
{
    private readonly EventProcessorClient _processor;
    private int _eventsSinceCheckpoint;

    public AzureTelemetrySource(string connectionString, string eventHubName, string consumerGroup,
        string storageConnectionString, string storageContainerName)
    {
        ConsumerGroup = consumerGroup;
        var storageClient = new BlobContainerClient(storageConnectionString, storageContainerName);
        _processor = new EventProcessorClient(storageClient, consumerGroup, connectionString, eventHubName);
    }

    public string ConsumerGroup { get; }

    public async Task StartAsync(Func<ReceivedEvent, Task> handler, CancellationToken cancellationToken)
    {
        _processor.ProcessEventAsync += async args =>
        {
            var telemetryEvent = JsonSerializer.Deserialize<TelemetryEvent>(args.Data.EventBody.ToString());
            if (telemetryEvent is not null)
                await handler(new ReceivedEvent(telemetryEvent, args.Partition.PartitionId, args.Data.SequenceNumber));

            if (Interlocked.Increment(ref _eventsSinceCheckpoint) >= 50)
            {
                Interlocked.Exchange(ref _eventsSinceCheckpoint, 0);
                await args.UpdateCheckpointAsync(args.CancellationToken);
            }
        };
        _processor.ProcessErrorAsync += args =>
        {
            Console.Error.WriteLine($"Event Hubs error on partition {args.PartitionId}: {args.Exception.Message}");
            return Task.CompletedTask;
        };

        await _processor.StartProcessingAsync(cancellationToken);
        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }
        catch (OperationCanceledException) { /* shutdown requested */ }
        await _processor.StopProcessingAsync();
    }
}
