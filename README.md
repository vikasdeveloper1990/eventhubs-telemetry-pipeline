# Event Hubs Telemetry Pipeline

An event-streaming pipeline in .NET for factory device telemetry: a producer simulates sensors on fictional plant equipment, streams readings through **Azure Event Hubs** (or a local file-based stand-in with the same semantics), and a processor consumes them with **consumer groups and checkpointing**, computing 1-minute window aggregates and raising anomaly alarms.

No Azure account? The whole pipeline runs locally — the local transport is a faithful teaching model of the real one (partitions, offsets, per-group checkpoints), not a mock that hides the concepts.

## Architecture

```mermaid
flowchart LR
    Sim[DeviceSimulator<br/>8 devices, 2 plants] --> Prod[Telemetry.Producer]
    Prod -->|partition key = DeviceId| Hub{{Event Hubs<br/>or local event log<br/>4 partitions}}
    Hub -->|consumer group: aggregator| Proc[Telemetry.Processor]
    Proc --> Agg[WindowAggregator<br/>1-min tumbling windows]
    Proc --> Alarm[Anomaly detection<br/>per-type thresholds]
    Proc -.->|checkpoints| CP[(Blob checkpoint store<br/>or local JSON file)]
```

```
src/
  Telemetry.Core/        TelemetryEvent, the producer/source/checkpoint abstractions,
                         and the local file transport (LocalEventLog & friends)
  Telemetry.Producer/    DeviceSimulator + console host; Azure or Local producer
  Telemetry.Processor/   Worker host; window aggregation + anomaly detection;
                         Azure EventProcessorClient source or local source
```

## The four concepts this project exists to teach

**Partitions.** An event hub is split into partitions (4 here); each event lands in exactly one. Ordering is guaranteed *within* a partition only. That's why the producer sets the **partition key to the DeviceId**: all readings from one device share a partition and arrive in order, so per-device windows are meaningful. Readings from different devices have no order relationship, and the code never pretends otherwise. (The local log hashes the key with FNV-1a — stable across processes, unlike `string.GetHashCode`.)

**Consumer groups.** A named, independent read position over the same stream. The processor runs in the `aggregator` group; add a second group (say, `alerting`) and it reads every event again, at its own pace, without disturbing the first. Groups are how you scale *readers with different jobs*; partitions are how you scale *throughput*.

**Checkpointing.** Periodically, a consumer records "I have processed partition 2 up to offset 4811." On restart it resumes there. The local source checkpoints to a JSON file you can open and inspect; the Azure source uses the standard Blob checkpoint store via `EventProcessorClient`, checkpointing every 50 events. Checkpoint less often = cheaper, more re-reading after a crash. Checkpoint every event = a storage write on the hot path. There is no free lunch, only a chosen trade-off.

**The exactly-once illusion.** Event Hubs delivers **at-least-once**. If the processor crashes after aggregating an event but before checkpointing, it will see that event again on restart. This code is honest about it: a few duplicated readings slightly move a 1-minute average — acceptable here, and the anomaly alarm deduplicates by tracking which devices are already in alarm. Systems that truly cannot double-count need idempotent writes or deduplication keys downstream; anyone who tells you their streaming pipeline is "exactly once" end-to-end is selling something.

**Backpressure.** When the processor is slow, nothing is dropped: events wait in the hub (or the file) until it's ready. Streaming systems absorb bursts by buffering, which is precisely why retention settings and consumer lag monitoring matter in production.

## Run it locally (no Azure)

Requires the .NET 8 SDK. Two terminals:

```bash
# Terminal 1 — start the processor (it will wait for events)
dotnet run --project src/Telemetry.Processor

# Terminal 2 — start producing simulated telemetry every 2 seconds
dotnet run --project src/Telemetry.Producer
```

The producer writes to a shared local event log (a temp directory, printed at startup); the processor tails it. Watch for:

- **Window summaries** every minute per device: reading count, average/max temperature, average vibration.
- **ANOMALY warnings** when a device crosses its per-type thresholds. The simulator injects a slow overheating fault into a random device every few minutes, so leave it running and one will fire.
- **Checkpoints** in `<event log dir>/checkpoints-aggregator.json`. Stop the processor, restart it, and it resumes where it left off instead of replaying everything. Delete the file to replay from the start.

## Run it against Azure Event Hubs

1. Create an Event Hubs namespace + a hub named `telemetry` (4 partitions is a good start), and a storage account with a container named `telemetry-checkpoints`.
2. Configure both apps (`Telemetry:Mode` = `Azure`):
   - Producer: `EventHubs:ConnectionString`, `EventHubs:Name`
   - Processor: the same, plus `EventHubs:StorageConnectionString`, `EventHubs:ConsumerGroup`
3. Run the same two commands. Nothing else changes — the processing code is identical, because both transports sit behind the same interfaces in `Telemetry.Core`.

## What it demonstrates

- Event streaming architecture with Azure Event Hubs (`EventHubProducerClient`, `EventProcessorClient`)
- Partition-key design and its ordering consequences
- Consumer groups and Blob-based checkpointing
- Tumbling-window aggregation on event time, with a late-data grace period
- Anomaly detection with per-device-class thresholds and alarm-transition deduplication
- A local transport that models the real semantics closely enough to develop against offline

## Honest limitations

- The local log is a teaching model: no retention, no throughput limits, no multi-machine coordination, and reading a whole partition file per poll is fine at demo scale only.
- Window flushing is driven by the newest event seen, so if the producer stops, the last window flushes via the processor's 10-second timer check against already-seen time — in production you'd add a wall-clock watermark or an explicit idle policy.
- Thresholds are static per device type. Real deployments learn baselines per individual device.

## License

MIT — see [LICENSE](LICENSE).
