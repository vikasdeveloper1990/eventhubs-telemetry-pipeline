using Telemetry.Core;

namespace Telemetry.Processor;

/// <summary>A completed 1-minute window for one device.</summary>
public sealed record WindowSummary(
    string DeviceId, DateTimeOffset WindowStart, int ReadingCount,
    double AverageTemperature, double MaxTemperature, double AverageVibration);

/// <summary>
/// Tumbling 1-minute windows per device, plus anomaly detection.
///
/// Windows are keyed by the EVENT's timestamp (event time, not processing
/// time) — the correct choice when events can arrive late or be replayed from
/// a checkpoint. A window is flushed once the newest event seen is 15 seconds
/// past its end; that grace period is the classic completeness/lateness
/// trade-off: longer grace, fewer missed late events, slower results.
/// </summary>
public sealed class WindowAggregator
{
    private sealed class Accumulator
    {
        public int Count;
        public double TemperatureSum;
        public double TemperatureMax = double.MinValue;
        public double VibrationSum;
    }

    // Temperature alarm thresholds per device type (°C). A furnace idling at
    // 210° is normal; a conveyor at 210° would be on fire. Absolute thresholds
    // are only meaningful per device class — a lesson real monitoring
    // systems learn the hard way.
    private static readonly Dictionary<string, double> TemperatureAlarmByType = new(StringComparer.OrdinalIgnoreCase)
    {
        ["press"] = 95, ["lathe"] = 80, ["conveyor"] = 65, ["pump"] = 75, ["furnace"] = 240,
    };
    private const double VibrationAlarm = 7.0; // mm/s, all device types

    private readonly Dictionary<(string DeviceId, DateTimeOffset WindowStart), Accumulator> _windows = new();
    private readonly HashSet<string> _devicesInAlarm = new();
    private DateTimeOffset _newestEventSeen = DateTimeOffset.MinValue;

    /// <summary>Adds one reading. Returns an anomaly description if this reading raises a NEW alarm.</summary>
    public string? Add(TelemetryEvent e)
    {
        var windowStart = new DateTimeOffset(e.Timestamp.Year, e.Timestamp.Month, e.Timestamp.Day,
            e.Timestamp.Hour, e.Timestamp.Minute, 0, e.Timestamp.Offset);
        var key = (e.DeviceId, windowStart);
        if (!_windows.TryGetValue(key, out var acc)) _windows[key] = acc = new Accumulator();

        acc.Count++;
        acc.TemperatureSum += e.TemperatureCelsius;
        acc.TemperatureMax = Math.Max(acc.TemperatureMax, e.TemperatureCelsius);
        acc.VibrationSum += e.VibrationMmPerSec;
        if (e.Timestamp > _newestEventSeen) _newestEventSeen = e.Timestamp;

        return CheckAlarm(e);
    }

    private string? CheckAlarm(TelemetryEvent e)
    {
        var tempLimit = TemperatureAlarmByType.GetValueOrDefault(e.DeviceType, 85);
        var inAlarm = e.TemperatureCelsius > tempLimit || e.VibrationMmPerSec > VibrationAlarm;

        // Report only the transition into alarm. A fault that lasts 3 minutes
        // is one incident, not 90 alerts — alert storms are how real alarms
        // get ignored.
        if (inAlarm && _devicesInAlarm.Add(e.DeviceId))
            return $"{e.DeviceId} ({e.DeviceType}, {e.Site}): temperature {e.TemperatureCelsius:F1}°C " +
                   $"(limit {tempLimit}°C), vibration {e.VibrationMmPerSec:F2} mm/s (limit {VibrationAlarm})";
        if (!inAlarm) _devicesInAlarm.Remove(e.DeviceId);
        return null;
    }

    /// <summary>Emits and removes every window that ended at least 15s before the newest event seen.</summary>
    public IReadOnlyList<WindowSummary> FlushCompleted()
    {
        var cutoff = _newestEventSeen.AddSeconds(-75); // window end (60s) + 15s grace
        var completed = _windows
            .Where(kvp => kvp.Key.WindowStart <= cutoff)
            .OrderBy(kvp => kvp.Key.WindowStart)
            .ToList();

        foreach (var (key, acc) in completed)
        {
            _windows.Remove(key);
        }

        return completed.Select(kvp => new WindowSummary(
            kvp.Key.DeviceId, kvp.Key.WindowStart, kvp.Value.Count,
            Math.Round(kvp.Value.TemperatureSum / kvp.Value.Count, 1),
            kvp.Value.TemperatureMax,
            Math.Round(kvp.Value.VibrationSum / kvp.Value.Count, 2))).ToList();
    }
}
