# StreamScale — Live Streaming & Kafka Learning Platform

A Java microservices project demonstrating live video delivery and distributed event processing. StreamScale combines an OBS/MediaMTX video pipeline with an Apache Kafka event pipeline for viewer interactions, analytics, consumer scaling, and fault-tolerance experiments.

## Highlights

- Three Kafka brokers running in KRaft mode, with partition leaders, follower replicas, and in-sync replicas (ISR).
- Spring Boot event producer and analytics consumer services.
- Eureka service discovery and Spring Cloud Gateway load balancing.
- Redis-backed live statistics and event-ID deduplication.
- Actual local live video through OBS, MediaMTX and HLS.
- Browser-based Kafka monitoring and an HTTP event load simulator.
- Practical experiments with offsets, consumer groups, partition assignments, rebalancing, and replication.

## Architecture

### Video delivery path

```mermaid
flowchart LR
    OBS["OBS Studio"] -->|RTMP| M["MediaMTX"]
    M -->|HLS| V["Browser video player"]
```

### Event processing path

```mermaid
flowchart LR
    U["Viewer / load simulator"] --> G["API Gateway :8080"]
    G --> S1["Stream service :8081"]
    G --> S2["Stream service :8083 (optional)"]
    S1 --> K["Kafka: live-events"]
    S2 --> K
    K --> A["Analytics consumer group"]
    A --> R["Redis statistics + deduplication"]
    G -->|Analytics and monitoring APIs| A
    E["Eureka :8761"] -. discovery .- G
    S1 -. registration .- E
    S2 -. registration .- E
    A -. registration .- E
```

**Design decision:** Kafka carries application events such as joins, likes, comments and shares, not the video frames. MediaMTX handles media delivery independently. A production platform serving millions of video viewers would additionally need distributed media infrastructure, origin capacity, CDN delivery, adaptive bitrate and capacity testing. This local project does not establish million-viewer capacity.

## Technology stack

| Layer | Technology |
| --- | --- |
| Backend | Java 21, Spring Boot 3.5.x, Maven |
| Event streaming | Apache Kafka 4.1.2, KRaft |
| Discovery and routing | Spring Cloud 2025.0.x, Netflix Eureka, Spring Cloud Gateway, Spring Cloud LoadBalancer |
| Analytics state | Redis |
| Video | OBS Studio, MediaMTX, RTMP, HLS |
| Frontend | Static HTML, CSS, JavaScript |
| Local infrastructure | Docker Compose |

## Project structure

```text
StreamScale/
├── backend/
│   ├── discovery-server/
│   ├── api-gateway/
│   ├── stream-service/
│   │   └── src/main/resources/static/
│   │       ├── index.html
│   │       └── monitor.html
│   └── analytics-service/
├── infrastructure/
│   ├── kafka/
│   ├── redis/
│   └── mediamtx/
├── docs/
└── README.md
```

## Services and ports

| Component | Local address / port | Responsibility |
| --- | --- | --- |
| Discovery server | 8761 | Service registry |
| API gateway | 8080 | Entry point, routing and load balancing |
| Stream service | 8081; optional 8083 | Accepts viewer events, publishes to Kafka, serves frontend |
| Analytics service | 8082; optional 8084 | Consumes events, updates and exposes analytics, monitors Kafka |
| Kafka broker 1 | 29092 | Broker and KRaft controller |
| Kafka broker 2 | 39092 | Broker and KRaft controller |
| Kafka broker 3 | 49092 | Broker and KRaft controller |
| Redis | 6379 | Shared statistics and processed-event state |
| MediaMTX | 1935 / 8888 | RTMP ingest / HLS playback |

The four Spring Boot applications are service types; additional instances do not create new service types.

## Kafka architecture

| Setting | Value |
| --- | --- |
| Topic | `live-events` |
| Partitions | 3 |
| Replication factor | 3 |
| Minimum in-sync replicas | 2 |
| Consumer group | `stream-analytics-group` |
| Producer acknowledgements | `all` |
| Message key | `userId` |
| Automatic topic creation | Disabled |

- A partition leader handles writes; followers replicate its log.
- The message key normally keeps events for a given user in the same partition, while partition count and partitioning strategy remain unchanged.
- Ordering is per partition, not globally across the topic.
- With three partitions, up to three consumers in the same group can actively consume distinct partitions at once. Additional group members remain idle.
- Three combined broker/controller nodes require a majority of two controllers for KRaft quorum. With two brokers lost, the cluster loses that majority and cannot satisfy the minimum two in-sync replicas for acknowledged writes.
- Offsets identify records within a partition. Consumer lag measures how far the committed position is behind the log end; it is not a measure of the number of video viewers.

### Producer configuration

| Property | Configured value |
| --- | --- |
| `acks` | all |
| `enable.idempotence` | true |
| `batch.size` | 32768 bytes |
| `linger.ms` | 5 |
| `buffer.memory` | 33554432 bytes |
| `compression.type` | lz4 |
| `max.in.flight.requests.per.connection` | 5 |
| `request.timeout.ms` | 30000 |
| `delivery.timeout.ms` | 120000 |
| `max.block.ms` | 10000 |

Batching and compression improve throughput by reducing overhead. These settings trade latency, memory consumption and retry behavior against throughput and durability.

### Consumer configuration

| Property | Configured value |
| --- | --- |
| `enable.auto.commit` | false |
| Spring listener acknowledgement mode | BATCH |
| `max.poll.records` | 100 |
| `max.poll.interval.ms` | 300000 |
| `fetch.min.bytes` | 1 |
| `fetch.max.wait.ms` | 500 |
| Spring listener concurrency | 3 (baseline; adjustable for scaling experiments) |

Batch acknowledgement commits offsets after successful processing of the records from a poll under the normal listener flow. A crash before commit can cause re-delivery. Redis event-ID deduplication is designed to avoid counting the same event twice.

## Live event model

```json
{
  "eventId": "generated-event-uuid",
  "userId": "USER-101",
  "streamId": "LIVE-01",
  "eventType": "LIKE",
  "message": "Example interaction",
  "timestamp": "2026-12-29T12:00:00Z"
}
```

Supported event types: JOIN, LEAVE, LIKE, COMMENT, SHARE.

### Redis storage

- Statistics hash: `streamscale:stream:<streamId>:stats`
- Processed event IDs: `streamscale:stream:<streamId>:processed`
- Redis-backed state is shared by analytics instances.
- The design uses atomic processing of deduplication and statistics updates through Redis scripting.
- Producer idempotence protects against certain producer retry duplicates; application-level deduplication protects against repeated processing of the same event ID. They address different failure scenarios.

This is not a claim of end-to-end exactly-once delivery. Retention of deduplication state, Redis durability, consumer error handling and recovery strategy matter.

## Run locally

### Prerequisites

Java 21, Maven, Docker with Compose, OBS Studio, and a browser. Run the following commands from the repository root in PowerShell.

### 1. Start infrastructure

```powershell
Push-Location infrastructure/kafka
docker compose up -d
docker compose ps
Pop-Location

Push-Location infrastructure/redis
docker compose up -d
Pop-Location

Push-Location infrastructure/mediamtx
docker compose up -d
Pop-Location
```

Create the topic if it does not already exist:

```powershell
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --create --if-not-exists --topic live-events --partitions 3 --replication-factor 3 --config min.insync.replicas=2
```

Verify the cluster:

```powershell
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic live-events
docker exec streamscale-redis redis-cli ping
```

### 2. Start Spring Boot applications

Run each command in a separate terminal. Start Eureka first, then the backend services and gateway.

```powershell
mvn -f backend/discovery-server/pom.xml spring-boot:run
```

```powershell
mvn -f backend/stream-service/pom.xml spring-boot:run
```

```powershell
mvn -f backend/analytics-service/pom.xml spring-boot:run
```

```powershell
mvn -f backend/api-gateway/pom.xml spring-boot:run
```

Open Eureka at http://localhost:8761/ and wait for the three client services to appear as UP.

### 3. Start live video

In OBS Studio, add a camera or screen capture source. Configure custom RTMP streaming to MediaMTX, using server `rtmp://localhost:1935` and stream key `live` for the existing live path. Start streaming and check MediaMTX logs:

```powershell
docker logs -f streamscale-mediamtx
```

Open http://localhost:8888/live/ to check HLS playback.

### 4. Open application

- Viewer UI: http://localhost:8080/ (through the gateway)
- Kafka monitor: http://localhost:8080/monitor.html
- Direct stream service monitor: http://localhost:8081/monitor.html
- Eureka: http://localhost:8761/

## API reference

| Method | Gateway path | Purpose |
| --- | --- | --- |
| POST | `/api/streams/events` | Publish a viewer event |
| GET | `/api/streams/instance` | Identify the serving producer instance |
| GET | `/api/analytics/{streamId}` | Fetch current statistics |
| GET | `/api/kafka/cluster` | View broker and partition information |
| GET | `/api/kafka/lag` | Inspect consumer lag |
| GET | `/api/kafka/consumer/status` | Inspect consumer status |
| POST | `/api/kafka/consumer/pause` | Request consumer pause |
| POST | `/api/kafka/consumer/resume` | Request consumer resume |

Monitoring and controls are local learning endpoints. When analytics is horizontally scaled, a pause or resume request to one instance is not a group-wide operation.

### Publish a sample event

```powershell
$body = @{
    userId = "USER-101"
    streamId = "LIVE-01"
    eventType = "LIKE"
    message = "Hello StreamScale"
} | ConvertTo-Json

Invoke-RestMethod -Uri "http://localhost:8080/api/streams/events" -Method POST -ContentType "application/json" -Body $body

Invoke-RestMethod "http://localhost:8080/api/analytics/LIVE-01"
```

## Practical experiments and observed results

### 1. REST-to-Kafka-to-Redis end-to-end test (29 December 2026)

Stream ID: `E2E-20261229174058`

Seven events through the API gateway were acknowledged as PUBLISHED. All used the same user key and were recorded on partition 0 with consecutive offsets 19414–19420.

| Statistic | Expected | Observed |
| --- | ---: | ---: |
| Active viewers | 0 | 0 |
| Total joins | 1 | 1 |
| Total leaves | 1 | 1 |
| Total likes | 3 | 3 |
| Total comments | 1 | 1 |
| Total shares | 1 | 1 |
| Total events | 7 | 7 |

The analytics API and Redis hash returned matching statistics.

### 2. Duplicate event processing test (29 December 2026)

Stream ID: `DUPLICATE-20261229174257`

Two identical LIKE records carrying the same event ID were submitted directly through the Kafka console producer. Analytics reported **one like and one total event**, demonstrating deduplication for this test scenario.

### 3. HTTP load simulator

A local test issued 1,000 events with five concurrent requests.

| Metric | Observed |
| --- | ---: |
| Successful HTTP requests | 1000 |
| Failed requests | 0 |
| Events per second | 243.88 |
| Average API latency | 20.44 ms |
| Partition 0 | 318 |
| Partition 1 | 341 |
| Partition 2 | 341 |

This is one local HTTP workload result, not Kafka's maximum throughput or a video-viewing capacity benchmark.

### 4. Producer horizontal scaling and load balancing

Start another instance of the same service from the repository root:

```powershell
mvn -f backend/stream-service/pom.xml spring-boot:run "-Dspring-boot.run.arguments=--server.port=8083"
```

Register the second instance with Eureka using a unique instance ID. Verify routing:

```powershell
1..10 | ForEach-Object {
    (Invoke-RestMethod "http://localhost:8080/api/streams/instance").instanceId
}
```

Observed gateway responses alternated between ports 8081 and 8083. This demonstrates client-side round-robin selection across the two registered producers.

### 5. Consumer group membership and rebalancing

```powershell
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group stream-analytics-group --members --verbose
```

Observed one member consuming all three partitions; after a second member joined, the group redistributed partitions (one member received one partition and the other received two).

For a controlled scaling experiment, set listener concurrency to one per analytics instance and vary the number of instances. With three partitions, six consumer threads in the same group cannot all receive partitions.

### 6. Broker fault tolerance

In a local test environment only, stop one broker, inspect leaders and ISR, and test event publication:

```powershell
docker stop streamscale-kafka-3
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic live-events
docker start streamscale-kafka-3
```

Wait for all replicas to return to the ISR before further experiments. Loss of two brokers was observed to make the Kafka event path unavailable. Recovery latency and single-broker fault behavior need controlled measurement before making availability claims.

### 7. Consumer lag

```powershell
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group stream-analytics-group
```

Compare CURRENT-OFFSET, LOG-END-OFFSET, and LAG. The monitor exposes consumer controls and lag history; pausing consumption while publishing events allows observation of backlog, then resuming allows observation of catch-up. A formal measured pause/recovery test is not recorded here.

## Interview and system design topics

- Kafka vs HTTP synchronous calls; event-driven architecture.
- KRaft metadata quorum vs partition leaders and replicas.
- Partition keys, ordering guarantees, offsets, ISR and durability.
- Producer batching, compression, acknowledgements and idempotence.
- Consumer groups, concurrency, rebalancing, lag and offset commits.
- At-least-once processing, application idempotency and Redis atomic updates.
- Eureka registration, dynamic service discovery and gateway routing.
- Horizontal scaling, round-robin load balancing and partition-based parallelism.
- Distinguishing media delivery from application event processing.
- Throughput, API latency, failure recovery and capacity planning.

## Limitations and next steps

- Local development environment only: all three brokers can share one physical host, so this is not independent-host high availability.
- Single Redis, Eureka and gateway instances remain single points of failure.
- A production deployment requires authentication, protected operational endpoints, TLS, secret management, and media delivery infrastructure.
- Redis deduplication state needs a deliberate retention strategy; state loss and offset recovery require additional testing.
- Further validation: all-consumers-offline recovery, abrupt process termination, broker recovery timing, comparative throughput and concurrent video/event workloads.
- Document high-level and low-level design, configuration, and repeatable experiment evidence in `docs/`.
- User services, payments, DLT, Kubernetes, Istio, CI/CD and cloud deployment are intentionally outside this local learning scope.

## Project purpose

StreamScale is a hands-on learning project for Java backend development, distributed systems, Kafka internals and system design. Its focus is measurable local experiments rather than unsupported production-scale claims.
