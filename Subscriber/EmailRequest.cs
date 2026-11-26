namespace Subscriber;

public class EmailRequest
{
    public string Id { get; set; }
    public string To { get; set; }
    public string Subject { get; set; }
    public string Body { get; set; }
    public DateTime CreatedUtc { get; set; }

    public EmailRequest(string id, string to, string subject, string body, DateTime createdUtc)
    {
        Id = id;
        To = to;
        Subject = subject;
        Body = body;
        CreatedUtc = createdUtc;
    }
}