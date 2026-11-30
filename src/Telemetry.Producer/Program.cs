using Microsoft.Extensions.Configuration;
using Telemetry.Core;
using Telemetry.Producer;

var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: true)
    .AddEnvironmentVariables()
    .Build();

var mode = configuration["Telemetry:Mode"] ?? "Local";
var intervalSeconds = configuration.GetValue("Telemetry:IntervalSeconds", 2);

ITelemetryProducer producer;
if (string.Equals(mode, "Azure", StringComparison.OrdinalIgnoreCase))
{
    var connectionString = configuration["EventHubs:ConnectionString"]
        ?? throw new InvalidOperationException("Set EventHubs:ConnectionString to use Azure mode.");
    var hubName = configuration["EventHubs:Name"] ?? "telemetry";
    producer = new AzureEventHubProducer(connectionString, hubName);
    Console.WriteLine($"Producing to Azure Event Hubs ('{hubName}') every {intervalSeconds}s. Ctrl+C to stop.");
}
else
{
    var dataDirectory = configuration["Local:DataDirectory"];
    var log = new LocalEventLog(string.IsNullOrWhiteSpace(dataDirectory) ? LocalEventLog.DefaultDirectory : dataDirectory);
    producer = new LocalTelemetryProducer(log);
    Console.WriteLine($"Producing to local event log at {log.Directory} ({log.PartitionCount} partitions) every {intervalSeconds}s. Ctrl+C to stop.");
}

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

var simulator = new DeviceSimulator();
var sent = 0;
try
{
    while (!cts.Token.IsCancellationRequested)
    {
        var batch = simulator.NextBatch();
        await producer.SendBatchAsync(batch, cts.Token);
        sent += batch.Count;

        if (sent % 40 == 0)
            Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] sent {sent} events");

        await Task.Delay(TimeSpan.FromSeconds(intervalSeconds), cts.Token);
    }
}
catch (OperationCanceledException)
{
    Console.WriteLine($"Stopped. Total events sent: {sent}");
}

if (producer is IAsyncDisposable disposable) await disposable.DisposeAsync();
