using Telemetry.Processor;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<TelemetryProcessingService>();

var host = builder.Build();
host.Run();
