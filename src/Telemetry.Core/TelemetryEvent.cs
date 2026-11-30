namespace Telemetry.Core;

/// <summary>
/// One sensor reading from one factory device. The PartitionKey (DeviceId) is
/// what guarantees ordering: all readings from one device land in the same
/// partition and are read in order, so window aggregates per device are
/// meaningful. Readings from different devices have no ordering relationship.
/// </summary>
public sealed record TelemetryEvent(
    string DeviceId,
    string DeviceType,          // press | lathe | conveyor | furnace | pump
    string Site,                // fictional plant name
    DateTimeOffset Timestamp,
    double TemperatureCelsius,
    double VibrationMmPerSec,
    double PressureKpa)
{
    /// <summary>The value used to choose a partition. Same device → same partition → ordered reads.</summary>
    public string PartitionKey => DeviceId;
}
