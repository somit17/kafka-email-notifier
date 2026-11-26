# Kafka Email Notifier

An event-driven email sender built with .NET 10 and Apache Kafka. A **Publisher** console app writes email requests to a Kafka topic. A **Subscriber** console app reads those requests from the topic and sends the emails through a local SMTP server (Mailpit). The two apps never call each other directly.

## Architecture

```mermaid
flowchart LR
    U[User] -->|enters To, Subject, Body| P[Publisher<br/>.NET console]
    P -->|ProduceAsync<br/>key = request Id| T[(Kafka topic<br/>email-requests<br/>3 partitions)]
    T -->|Consume<br/>group: email-sender| S[Subscriber<br/>.NET console]
    S -->|SMTP port 1025| M[Mailpit<br/>inbox at :8025]
    P -.->|AdminClient creates topics<br/>at startup| T
```

## Message flow

```mermaid
sequenceDiagram
    participant User
    participant Publisher
    participant Kafka
    participant Subscriber
    participant Mailpit

    User->>Publisher: Enter To, Subject, Body
    Publisher->>Kafka: Produce EmailRequest (JSON), acks=all
    Kafka-->>Publisher: Stored at partition/offset
    Kafka->>Subscriber: Deliver message
    Subscriber->>Mailpit: Send email via SMTP
    Mailpit-->>Subscriber: Accepted
    Subscriber->>Kafka: Commit offset
```

The Subscriber commits the offset only after the email is sent. If it crashes before the commit, the message is read again on restart. This gives at-least-once delivery.

## Tech stack

| Part | Technology |
|---|---|
| Message broker | Apache Kafka 3.8 (KRaft mode, no Zookeeper), Docker |
| Kafka client | Confluent.Kafka 2.16.0 |
| Email | MailKit 4.8.0 |
| Local SMTP inbox | Mailpit, Docker |
| Runtime | .NET 10 console apps |

## Project structure

```
kafka-email-notifier/
├── Publisher/          Creates topics, publishes email requests
├── Subscriber/         Consumes requests, sends emails
├── docker-compose.yml  Kafka and Mailpit
└── KafkaEmailNotifier.slnx
```

## Topics

| Topic | Partitions | Purpose |
|---|---|---|
| `email-requests` | 3 | Email requests from the Publisher |
| `email-requests-dlq` | 1 | Reserved for requests that fail to send (planned) |

Topics are created by the Publisher on startup through Kafka's `AdminClient`. Automatic topic creation is disabled in `docker-compose.yml`.

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [.NET 10 SDK](https://dotnet.microsoft.com/download)

No cloud account is needed. Everything runs locally.

## Getting started

1. Start Kafka and Mailpit:

   ```bash
   docker compose up -d
   ```

2. Start the Subscriber in one terminal:

   ```bash
   dotnet run --project Subscriber
   ```

3. Start the Publisher in another terminal:

   ```bash
   dotnet run --project Publisher
   ```

4. Enter an email request in the Publisher, for example:

   ```
   To: test@example.com
   Subject: Hello
   Body: Sent through Kafka
   ```

5. The Subscriber prints `Sent email <id> to <address>`. Open **http://localhost:8025** to see the email in Mailpit.

To stop the Subscriber, press Ctrl+C. To stop Docker services, run `docker compose down`.

## Ports

| Service | Address | Used for |
|---|---|---|
| Kafka | `localhost:9092` | Publisher and Subscriber connections |
| Mailpit SMTP | `localhost:1025` | Subscriber sends email here |
| Mailpit web UI | `http://localhost:8025` | View received emails |

## Design decisions

- **Decoupling:** The Publisher doesn't know whether the Subscriber is running. If the Subscriber is down, requests wait in Kafka.
- **Keys:** Each message uses the request ID as its key, so Kafka routes it to a partition consistently.
- **Consumer group:** The Subscriber uses the group `email-sender`. Kafka stores the group's offsets, so restarting the Subscriber doesn't resend emails that were already sent. Running several Subscribers in the same group splits the partitions between them.
- **Manual offset commit:** Auto-commit is off. Offsets are committed only after a successful send.
- **Acks = All:** The Publisher waits until Kafka has safely stored each message.

## Roadmap

- [ ] Retry failed sends a few times before giving up
- [ ] Send messages that still fail to `email-requests-dlq`
- [ ] Move the shared `EmailRequest` model into a class library
- [ ] Optional: replace the console input with a minimal API endpoint
- [ ] Optional: deploy the Subscriber to Azure Functions with Event Hubs or Azure Communication Services