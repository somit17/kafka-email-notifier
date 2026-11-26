using System.Text.Json;
using Confluent.Kafka;
using MailKit.Net.Smtp;
using MailKit.Security;
using MimeKit;
using Subscriber;

const string BootstrapServers = "localhost:9092";
const string RequestTopic = "email-requests";
const string GroupId = "email-sender";

// Step 1: consumer configuration
var config = new ConsumerConfig
{
    BootstrapServers = BootstrapServers,
    GroupId = GroupId,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false
};

// Step 2: create the consumer and subscribe to the topic
using var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe(RequestTopic);

// Step 3: stop cleanly on Ctrl+C
using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

Console.WriteLine("Subscriber started. Waiting for email requests (Ctrl+C to stop)...");

// Step 4: the main loop
try
{
    while (true)
    {
        var result = consumer.Consume(cts.Token);
        var request = JsonSerializer.Deserialize<EmailRequest>(result.Message.Value);

        if (request is null)
        {
            Console.WriteLine($"Skipping empty message at {result.TopicPartitionOffset}");
            consumer.Commit(result);
            continue;
        }

        await SendEmailAsync(request);

        // Step 5: commit only after the email was sent
        consumer.Commit(result);
        Console.WriteLine($"Sent email {request.Id} to {request.To}");
    }
}
catch (OperationCanceledException)
{
    Console.WriteLine("Stopping subscriber.");
}
finally
{
    consumer.Close();
}

// Step 6: send the email through Mailpit's SMTP server
async Task SendEmailAsync(EmailRequest request)
{
    var message = new MimeMessage();
    message.From.Add(MailboxAddress.Parse("noreply@local.test"));
    message.To.Add(MailboxAddress.Parse(request.To));
    message.Subject = request.Subject;
    message.Body = new TextPart("plain") { Text = request.Body };

    using var smtp = new SmtpClient();
    await smtp.ConnectAsync("localhost", 1025, SecureSocketOptions.None);
    await smtp.SendAsync(message);
    await smtp.DisconnectAsync(true);
}