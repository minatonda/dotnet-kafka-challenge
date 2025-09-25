
# EventService — .NET 8 + Kafka (Redpanda) Code Challenge Base

A minimal microservice that:
- `POST /events` — accepts a user activity event (login/logout/purchase), publishes to Kafka and returns **202 Accepted**.
- A background Kafka consumer reads from the topic and appends processed events to a **thread‑safe in‑memory store**.
- `GET /events?limit=100` — returns the list of processed events (eventual consistency is expected).

## Stack
- .NET 8 (ASP.NET Core Web API)
- Confluent.Kafka client
- Redpanda (Kafka API compatible) via docker-compose
- In‑memory thread‑safe store (ConcurrentQueue)

## Run (with Docker)
```bash
docker compose up --build
```

Service: http://localhost:8080/swagger

## cURL examples
```bash
# POST (server will fill timestamp if omitted)
curl -s -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -d '{"userId":"u-123","type":"login","data":{"ip":"1.2.3.4"}}' -i

# GET
curl -s "http://localhost:8080/events?limit=10" | jq .
```

## Local dev (no Docker)
1. Ensure Kafka is reachable (e.g., Redpanda on localhost:19092 or Confluent Cloud).
2. Update **appsettings.json** `Kafka:BootstrapServers` accordingly.
3. From `src/EventService`:
```bash
dotnet restore
dotnet run
```
Open http://localhost:8080/swagger

## Notes & Limitations
- In‑memory storage only; data is lost on restart.
- Minimal validation on `type` (allowed: `login|logout|purchase`).
- Eventual consistency between POST and GET is expected since the consumer processes asynchronously.

## Project Layout
```
src/EventService/
  Controllers/EventsController.cs
  Models/UserEvent.cs
  Services/ (KafkaProducer, KafkaConsumerService, InMemoryEventStore)
  Program.cs
  EventService.csproj
  Dockerfile
docker-compose.yml
```

## Configuration
All Kafka options can be set via env vars (override appsettings):
- `Kafka__BootstrapServers` (default `redpanda:9092`)
- `Kafka__Topic` (default `user-events`)
- `Kafka__GroupId` (default `event-service-consumer`)
```
