using System.Text;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;
using Azure.Storage.Blobs;


namespace EventHubConsumer
{
    public class Program
    {
        // === Your provided connection details ===
        private const string BlobConnectionString =
            "";
        private const string BlobContainerName = "check-pointer1";

        private const string EventHubsConnectionString =
            "";
        private const string EventHubName = "evh-1";

        // NOTE: The default consumer group name is "$Default" (capital D).
        private const string ConsumerGroup = EventHubConsumerClient.DefaultConsumerGroupName; // "$Default"

        // Checkpoint policy
        private const int CheckpointEveryNEvents = 50;          // checkpoint after N events per partition
        private static readonly TimeSpan CheckpointEvery = TimeSpan.FromSeconds(5); // or every 30s, whichever comes first

        static async Task Main()
        {
            Console.WriteLine("Starting EventProcessorClient. Press Ctrl+C to stop.");

            // Cancellation support (Ctrl+C)
            using var cts = new CancellationTokenSource();
            Console.CancelKeyPress += (s, e) =>
            {
                e.Cancel = true;
                cts.Cancel();
                Console.WriteLine("Stopping...");
            };

            // Create Blob container client for checkpoints/leases
            var blobContainerClient = new BlobContainerClient(BlobConnectionString, BlobContainerName);
            await blobContainerClient.CreateIfNotExistsAsync(cancellationToken: cts.Token);

            // Create the processor
            var processor = new EventProcessorClient(
                checkpointStore: blobContainerClient,
                consumerGroup: ConsumerGroup,
                connectionString: EventHubsConnectionString,
                eventHubName: EventHubName
            );

            // Track per-partition counters and timers
            var partitionState = new System.Collections.Concurrent.ConcurrentDictionary<string, PartitionTracker>();

            processor.ProcessEventAsync += async args =>
            {
                if (args.HasEvent)
                {
                    var data = args.Data;
                    var body = Encoding.UTF8.GetString(data.EventBody.ToArray());

                    Console.WriteLine(
                        $"[{DateTime.UtcNow:O}] " +
                        $"Partition={args.Partition.PartitionId} " +
                        $"Seq={data.SequenceNumber} " +
                        $"Offset={data.Offset} " +
                        $"EnqTimeUtc={data.EnqueuedTime.UtcDateTime:O}\n" +
                        $"Body: {body}\n");

                    var tracker = partitionState.GetOrAdd(
                        args.Partition.PartitionId,
                        _ => new PartitionTracker(CheckpointEveryNEvents, CheckpointEvery));

                    tracker.EventsSinceLastCheckpoint++;

                    // Time-based checkpoint
                    var now = DateTime.UtcNow;
                    if (tracker.LastCheckpointUtc == default || (now - tracker.LastCheckpointUtc) >= CheckpointEvery)
                    {
                        await args.UpdateCheckpointAsync(cts.Token);
                        tracker.LastCheckpointUtc = now;
                        tracker.EventsSinceLastCheckpoint = 0;
                        Console.WriteLine($"✔️  Time-based checkpoint on partition {args.Partition.PartitionId} at Seq {data.SequenceNumber}");
                    }
                    // Count-based checkpoint
                    else if (tracker.EventsSinceLastCheckpoint >= CheckpointEveryNEvents)
                    {
                        await args.UpdateCheckpointAsync(cts.Token);
                        tracker.LastCheckpointUtc = now;
                        tracker.EventsSinceLastCheckpoint = 0;
                        Console.WriteLine($"✔️  Count-based checkpoint on partition {args.Partition.PartitionId} at Seq {data.SequenceNumber}");
                    }
                } else
                {
                    Console.WriteLine(".");
                }
            };

            processor.ProcessErrorAsync += args =>
            {
                Console.WriteLine($"⚠️  Error on Partition '{args.PartitionId ?? "-"}': {args.Exception.Message}");
                return Task.CompletedTask;
            };

            processor.PartitionInitializingAsync += args =>
            {
                // Optional: start from latest or earliest. Default is latest.
                // To start from beginning on first run (no checkpoints), uncomment:
                // args.DefaultStartingPosition = EventPosition.Earliest;
                Console.WriteLine($"Initializing partition {args.PartitionId} (StartingPosition={args.DefaultStartingPosition}).");
                return Task.CompletedTask;
            };

            processor.PartitionClosingAsync += args =>
            {
                Console.WriteLine($"Closing partition {args.PartitionId} (Reason={args.Reason}).");
                partitionState.TryRemove(args.PartitionId, out _);
                return Task.CompletedTask;
            };

            // Start processing
            await processor.StartProcessingAsync(cts.Token);

            try
            {
                // Keep running until cancelled
                while (!cts.IsCancellationRequested)
                {
                    await Task.Delay(500, cts.Token);
                }
            }
            catch (OperationCanceledException) { /* expected on Ctrl+C */ }
            finally
            {
                // Stop processing gracefully
                await processor.StopProcessingAsync();
                Console.WriteLine("Processor stopped.");
            }
        }

        private sealed class PartitionTracker
        {
            public int EventsSinceLastCheckpoint;
            public DateTime LastCheckpointUtc;
            public readonly int CountThreshold;
            public readonly TimeSpan TimeThreshold;

            public PartitionTracker(int countThreshold, TimeSpan timeThreshold)
            {
                CountThreshold = countThreshold;
                TimeThreshold = timeThreshold;
            }
        }
    }

}
