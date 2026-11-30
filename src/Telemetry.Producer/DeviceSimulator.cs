using Telemetry.Core;

namespace Telemetry.Producer;

/// <summary>
/// Generates realistic telemetry for a fictional factory: five device types
/// across two plants, each with its own baseline behaviour, slow drift over
/// the day, sensor noise — and an occasional injected fault so the anomaly
/// detector downstream has something real to catch.
/// </summary>
public sealed class DeviceSimulator
{
    private sealed record DeviceProfile(string Id, string Type, string Site, double BaseTemp, double BaseVibration, double BasePressure);

    private static readonly DeviceProfile[] Devices =
    [
        new("press-01",    "press",    "Riverton Plant", 62, 3.2, 540),
        new("press-02",    "press",    "Riverton Plant", 64, 3.5, 545),
        new("lathe-01",    "lathe",    "Riverton Plant", 48, 2.1, 410),
        new("conveyor-01", "conveyor", "Riverton Plant", 35, 1.4, 300),
        new("furnace-01",  "furnace",  "Kestrel Works",  210, 0.9, 260),
        new("furnace-02",  "furnace",  "Kestrel Works",  205, 1.1, 255),
        new("pump-01",     "pump",     "Kestrel Works",  44, 2.8, 620),
        new("pump-02",     "pump",     "Kestrel Works",  43, 2.6, 615),
    ];

    private readonly Random _random = new();
    private readonly Dictionary<string, double> _faultHeat = new(); // deviceId -> extra degrees while a fault is active
    private int _tick;

    public IReadOnlyList<TelemetryEvent> NextBatch()
    {
        _tick++;
        var now = DateTimeOffset.UtcNow;
        var events = new List<TelemetryEvent>(Devices.Length);

        foreach (var device in Devices)
        {
            // Slow sinusoidal drift (machines warm up and cool down over hours),
            // compressed here so a short demo run still shows movement.
            var drift = Math.Sin(_tick / 30.0 + device.Id.Length) * 4.0;
            var noise = (_random.NextDouble() - 0.5) * 1.6;

            // Fault injection: occasionally a device starts overheating and
            // vibrating harder until the fault "clears". Roughly one fault per
            // device per ~10 minutes at the default 2s cadence.
            if (!_faultHeat.ContainsKey(device.Id) && _random.NextDouble() < 0.001)
                _faultHeat[device.Id] = 0;
            if (_faultHeat.TryGetValue(device.Id, out var heat))
            {
                heat += 1.5;
                if (heat > 38) _faultHeat.Remove(device.Id);
                else _faultHeat[device.Id] = heat;
            }

            var fault = _faultHeat.GetValueOrDefault(device.Id);
            events.Add(new TelemetryEvent(
                DeviceId: device.Id,
                DeviceType: device.Type,
                Site: device.Site,
                Timestamp: now,
                TemperatureCelsius: Math.Round(device.BaseTemp + drift + noise + fault, 1),
                VibrationMmPerSec: Math.Round(Math.Max(0.1, device.BaseVibration + (_random.NextDouble() - 0.5) * 0.6 + fault * 0.12), 2),
                PressureKpa: Math.Round(device.BasePressure + (_random.NextDouble() - 0.5) * 12, 0)));
        }

        return events;
    }
}
