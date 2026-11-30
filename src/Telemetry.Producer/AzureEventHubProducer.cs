using System.Text.Json;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;
using Telemetry.Core;

namespace Telemetry.Producer;

/// <summary>
/// Azure Event Hubs producer. The one idea that matters is on display in
/// SendBatchAsync: the partition key. Setting PartitionKey = DeviceId makes
/// the service hash it and route every reading from one device to the same
/// partition, which is what buys per-device ordering downstream.
/// </summary>
public sealed class AzureEventHubProducer(string connectionString, string eventHubName) : ITelemetryProducer, IAsyncDisposable
{
    private readonly EventHubProducerClient _client = new(connectionString, eventHubName);

    public async Task SendAsync(TelemetryEvent telemetryEvent, CancellationToken cancellationToken = default) =>
        await SendBatchAsync([telemetryEvent], cancellationToken);

    public async Task SendBatchAsync(IReadOnlyList<TelemetryEvent> batch, CancellationToken cancellationToken = default)
    {
        // Batch per partition key: a batch goes to exactly one partition, so
        // events with different keys need different batches.
        foreach (var group in batch.GroupBy(e => e.PartitionKey))
        {
            var options = new CreateBatchOptions { PartitionKey = group.Key };
            using var eventBatch = await _client.CreateBatchAsync(options, cancellationToken);
            foreach (var telemetryEvent in group)
            {
                var eventData = new EventData(JsonSerializer.SerializeToUtf8Bytes(telemetryEvent));
                if (!eventBatch.TryAdd(eventData))
                    throw new InvalidOperationException("Event too large for the batch — reduce batch size or payload.");
            }
            await _client.SendAsync(eventBatch, cancellationToken);
        }
    }

    public async ValueTask DisposeAsync() => await _client.DisposeAsync();
}
