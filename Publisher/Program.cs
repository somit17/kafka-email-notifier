using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Publisher;

const string BootstrapServers = "localhost:9092";
const string RequestTopic = "email-requests";
const string DlqTopic = "email-requests-dlq";


// make sure the topics exist
await CreateTopicsAsync();

// Producer
using var producer = new ProducerBuilder<string, string>(new ProducerConfig
{
    BootstrapServers = BootstrapServers,
    Acks = Acks.All
}).Build();


Console.WriteLine("Email request publisher. Leave 'To' empty to quit.");

while (true)
{
    Console.Write("To: ");
    var to = Console.ReadLine();
    if (string.IsNullOrWhiteSpace(to)) break;

    Console.Write("Subject: ");
    var subject = Console.ReadLine() ?? "";

    Console.Write("Body: ");
    var body = Console.ReadLine() ?? "";

    var request = new EmailRequest(Guid.NewGuid().ToString(), to, subject, body, DateTime.UtcNow);
    var json = JsonSerializer.Serialize(request);

    var result = await producer.ProduceAsync(RequestTopic, new Message<string, string>
    {
        Key = request.Id,
        Value = json
    });

    Console.WriteLine($"Published {request.Id} to {result.TopicPartitionOffset}\n");
}

// Helper: creates the topics using Kafka's AdminClient
async Task CreateTopicsAsync()
{
    using var admin = new AdminClientBuilder(new AdminClientConfig
    {
        BootstrapServers = BootstrapServers
    }).Build();
    try
    {
        await admin.CreateTopicsAsync(new[]
        {
            new TopicSpecification { Name = RequestTopic, NumPartitions = 3, ReplicationFactor = 1 },
            new TopicSpecification { Name = DlqTopic, NumPartitions = 1, ReplicationFactor = 1 }
        });
        Console.WriteLine("Topics created.");
    }
    catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
    {
        Console.WriteLine("Topics already exist, continuing.");
    }
}