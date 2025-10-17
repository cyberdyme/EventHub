using System.Text;
using Azure;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;

namespace EventHubPublisher
{
    class Program
    {
        private const string connectionString = "";
        private const string eventHubName = "evh-1";

        static async Task Main(string[] args)
        {
            Console.WriteLine("Publishing message to Azure Event Hub...");

            // Create an EventHubProducerClient
            await using var producerClient = new EventHubProducerClient(connectionString);

            // Create a batch
            using EventDataBatch eventBatch = await producerClient.CreateBatchAsync();

            // Prepare a message
            string messageBody = "Hello Event Hub! - "+Guid.NewGuid().ToString();
            Console.WriteLine($"Sending message: {messageBody}");

            if (!eventBatch.TryAdd(new EventData(Encoding.UTF8.GetBytes(messageBody))))
            {
                throw new Exception("Message is too large for the batch and cannot be sent.");
            }

            // Send the batch
            await producerClient.SendAsync(eventBatch);

            Console.WriteLine("Message sent successfully!");
        }
    }
}