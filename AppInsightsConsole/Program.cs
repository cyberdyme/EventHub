using Microsoft.ApplicationInsights.DataContracts;

internal class Program
{
    private static async Task Main()
    {
        var connectionString =
            "";

        using var ai = new ApplicationInsightsService(connectionString);

        // Send a few simple signals
        ai.TrackTrace("App starting (custom trace).");
        ai.TrackMetric("StartupRandom", new Random().NextDouble() * 100);

        // Your activity with step events (shows TraceId/SpanId in event properties)
        ai.TrackActivity("AppInsightsConsole-Demo", steps: 5, workDelayMs: 100);

        // An example exception
        try
        {
            throw new InvalidOperationException("Demo exception for Application Insights.");
        }
        catch (Exception ex)
        {
            ai.TrackException(ex);
        }

        // Make sure everything is sent before exit
        await ai.FlushAsync();

        Console.WriteLine("Telemetry sent. Check Logs: traces, customEvents, customMetrics, exceptions.");
    }
}
