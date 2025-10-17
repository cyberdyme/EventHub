using System.Diagnostics;
using Microsoft.ApplicationInsights;
using Microsoft.ApplicationInsights.Extensibility;

public class ApplicationInsightsService : IDisposable
{
    private readonly TelemetryClient _telemetryClient;
    private static readonly ActivitySource _activitySource = new("AppInsightsConsole");

    public ApplicationInsightsService(string connectionString)
    {
        var config = TelemetryConfiguration.CreateDefault();
        config.ConnectionString = connectionString;

        _telemetryClient = new TelemetryClient(config);
        _telemetryClient.Context.Cloud.RoleName = "AiConsoleSample";
        _telemetryClient.Context.Component.Version = "1.0.0";
    }

    public void TrackActivity(string activityName, int steps = 5, int workDelayMs = 100)
    {
        using var activity = _activitySource.StartActivity(activityName);
        for (var i = 0; i < steps; i++)
        {
            Console.WriteLine($"Processing step {i + 1}/{steps}...");

            _telemetryClient.TrackEvent(
                "ProcessingStep",
                new Dictionary<string, string?>
                {
                    ["ActivityName"] = activityName,
                    ["TraceId"] = activity?.TraceId.ToString(),
                    ["SpanId"] = activity?.SpanId.ToString(),
                    ["Step"] = (i + 1).ToString()
                });

            Thread.Sleep(workDelayMs);
        }
    }

    public void TrackTrace(string message) => _telemetryClient.TrackTrace(message);
    public void TrackException(Exception ex) => _telemetryClient.TrackException(ex);
    public void TrackMetric(string name, double value) => _telemetryClient.TrackMetric(name, value);

    /// <summary>
    /// Flush and give the channel a moment to transmit.
    /// Call before the app exits.
    /// </summary>
    public async Task FlushAsync(int waitMs = 5000)
    {
        _telemetryClient.Flush();
        await Task.Delay(waitMs);
    }

    public void Dispose() => _telemetryClient?.Flush();
}
