# StreamScale — High-Level Design (HLD)

## 1. Objective

StreamScale is a local learning platform for live video streaming and distributed event processing. It demonstrates how independent microservices communicate asynchronously with Kafka, how partitions and replicas work, how statistics are shared through Redis, and how services scale through discovery and load balancing.

This document separates the implemented local architecture from hypothetical production-scale design. Million-viewer capacity has not been validated.

## 2. Requirements

### Functional requirements

- Broadcast live camera or screen video using OBS.
- Play live video through MediaMTX HLS.
- Accept JOIN, LEAVE, LIKE, COMMENT and SHARE events.
- Publish viewer events asynchronously to Kafka.
- Aggregate and expose stream statistics through an analytics API.
- Avoid double-counting previously processed event IDs.
- Observe Kafka brokers, partition leaders, ISR, offsets and consumer lag.
- Generate a controlled HTTP event workload and inspect consumer behavior.

### Non-functional design goals

- Scalability: independently scale API producers and analytics consumers.
- Durability: replicate Kafka records and acknowledge writes according to the configured ISR requirement.
- Availability: tolerate a single broker failure under healthy replica and quorum conditions.
- Consistency: maintain per-partition ordering and atomic analytics updates.
- Observability: expose operational measurements and test failure behavior.

These are design goals, not production service-level guarantees.

## 3. Architecture

### Media plane — live video

```mermaid
flowchart LR
    OBS["OBS camera / screen"] -->|RTMP| M["MediaMTX"]
    M -->|HLS playlists and segments| V["Browser video player"]
```

### Event plane — viewer interactions

```mermaid
flowchart TD
    U["Viewer UI / load simulator"] --> G["API Gateway :8080"]
    G -->|lb://stream-service| S1["Stream Service :8081"]
    G -->|lb://stream-service| S2["Stream Service :8083 optional"]
    S1 --> K["Kafka: live-events"]
    S2 --> K
    K --> A["Analytics Consumer Group"]
    A --> R["Redis"]
    G -->|Read statistics and monitoring| A
    E["Eureka :8761"] -. discovery .- G
    S1 -. registration .- E
    S2 -. registration .- E
    A -. registration .- E
```

Video does not pass through Kafka. Separating the two planes prevents interaction processing from becoming a mandatory dependency for delivering video segments. However, shared hardware or frontend error handling can still create indirect dependencies.

## 4. Component responsibilities

| Component | Responsibility | Deployment in the local project |
| --- | --- | --- |
| API Gateway | Entry point and load-balanced routing | 8080 |
| Discovery Server | Registry for dynamic service lookup | 8761 |
| Stream Service | Validates events and publishes them to Kafka | 8081, optionally 8083 |
| Analytics Service | Processes events, exposes analytics and monitoring | 8082, optionally more instances |
| Kafka | Durable partitioned event log | Three KRaft broker/controller containers |
| Redis | Shared counters and event deduplication state | One local instance |
| OBS | Captures and encodes the live source | Desktop application |
| MediaMTX | Media ingest and HLS delivery | RTMP 1935, HLS 8888 |

There are four Spring Boot applications, including two business services and two infrastructure-facing services. User and payment services are intentionally excluded.

## 5. Event processing flow

```mermaid
sequenceDiagram
    participant U as Viewer
    participant G as Gateway
    participant S as Stream Service
    participant K as Kafka
    participant A as Analytics
    participant R as Redis
    U->>G: POST /api/streams/events
    G->>S: Route to registered service instance
    S->>K: Publish JSON event with userId key
    K-->>S: Acknowledged partition and offset
    S-->>G: PUBLISHED response
    G-->>U: Event receipt
    K->>A: Consume records
    A->>R: Atomically deduplicate and update counters
    R-->>A: Result
    Note over A,K: Commit offsets after successful poll-batch processing
    U->>G: GET /api/analytics/{streamId}
    G->>A: Retrieve statistics
    A->>R: Read stream hash
    R-->>A: Statistics
    A-->>G: Statistics response
    G-->>U: Current statistics
```

The publication response confirms the producer's acknowledged write, not the completion of analytics processing. Analytics is eventually consistent with successfully published events; temporary lag is expected.

## 6. Kafka design

- Topic: `live-events`.
- Three partitions, replication factor three, minimum ISR two.
- Three combined broker/controller nodes in KRaft mode.
- Producer acknowledgements: all; producer idempotence enabled.
- Key: userId. Kafka normally routes a stable key to the same partition when the partition count and partitioning strategy are unchanged.
- Consumer group: `stream-analytics-group`.
- Consumer concurrency: configurable; baseline three.
- Automatic offset commits disabled, Spring listener acknowledgement mode BATCH.

Example initial leader placement (actual leaders may change):

| Partition | Leader | Followers |
| --- | --- | --- |
| P0 | Broker 1 | Brokers 2 and 3 |
| P1 | Broker 2 | Brokers 3 and 1 |
| P2 | Broker 3 | Brokers 1 and 2 |

A partition leader accepts writes; followers replicate the log. ISR is the set of replicas currently considered in sync, including the leader when healthy. A KRaft controller majority is separate from a partition's ISR.

With three partitions, a maximum of three consumers per group can actively own distinct partitions simultaneously. If four consumers join, at least one has no partition. Adding consumers in a different group allows independent processing, not extra parallelism for the original group.

Increasing partitions can redistribute keys and therefore affect per-key ordering across the old and new partition layout. Production partition growth needs planning.

## 7. Redis and consistency

Statistics are stored as a hash:

```text
streamscale:stream:<streamId>:stats
```

Processed event IDs use a separate Redis set:

```text
streamscale:stream:<streamId>:processed
```

An atomic Redis operation can check whether the event ID was processed and update the counters only once. Atomicity prevents concurrent analytics workers from performing a separate check and increment race.

Kafka producer idempotence and Redis event-ID deduplication address different problems. A consumer can re-read a record if it crashes before offset commit. Deduplication can suppress that repeat while its event-ID state survives. A repeated HTTP request that generates a new event ID is not necessarily deduplicated.

The design does not guarantee end-to-end exactly-once delivery. Redis durability, offset recovery, deduplication retention and client idempotency all matter.

A production analytics model also needs explicit rules for viewer sessions, duplicate JOIN/LEAVE requests, reconnects and expired sessions.

## 8. Capacity estimation — hypothetical interview exercise

Assume 1,000,000 simultaneous viewers, with each viewer generating one interaction every 10 seconds on average.

```text
Average event rate = 1,000,000 / 10
                   = 100,000 events/second

Assumed serialized record size = 500 bytes

Logical event ingress = 100,000 × 500
                      = 50 MB/s (decimal)

Approximate replicated payload = 50 × 3
                               = 150 MB/s across replicas

24-hour uncompressed replicated payload = 150 MB/s × 86,400
                                         = 12.96 TB
```

The replicated payload figure represents aggregate log bytes, not necessarily network bandwidth. This ignores compression, protocol overhead, indexes, traffic spikes, batching and retention variation.

If a representative benchmark establishes a conservative sustainable rate of 5,000 events/second per partition under the chosen hardware, message size, consumer workload and durability settings:

```text
Minimum estimated partitions = ceil(100,000 / 5,000) = 20
Illustrative planned partitions = 30 (50% extra headroom)
```

The 5,000 figure is a hypothetical assumption, not a universal Kafka limit or a measured StreamScale result. Benchmark real workloads before choosing partitions, brokers, storage, network and consumer capacity. Gateway and Redis throughput must also be measured. A total of 30 partitions gives at most 30 active consumers per group.

### Media bandwidth calculation

Assume average viewing bitrate is 3 Mbps:

```text
1,000,000 viewers × 3 Mbps = 3,000,000 Mbps = 3 Tbps
```

This is approximate aggregate viewer-facing media traffic. It is not Kafka ingress and is not a requirement for a single origin to serve all those connections. A production media design would use CDN caches/edge delivery, origin protection, adaptive bitrate encoding and multiple delivery locations.

## 9. Scaling strategy

### Implemented local scaling

- Run multiple Stream Service instances; Eureka registers each instance under the same service name.
- Gateway resolves the service name and distributes requests.
- Add Analytics Service instances or adjust concurrency within the same consumer group.
- Kafka assigns partitions across consumers and rebalances on membership changes.
- Redis stores shared analytics state so different consumers can update the same stream.

### Proposed production evolution (not implemented)

```mermaid
flowchart TD
    OBS["Broadcast source"] --> ING["Media ingest"]
    ING --> ABR["Adaptive bitrate encoding"]
    ABR --> O["Media origins"]
    O --> CDN["CDN edge delivery"]
    CDN --> V["Video viewers"]
    V --> GW["Load-balanced API gateways"]
    GW --> S["Producer service pool"]
    S --> K["Multi-host Kafka cluster"]
    K --> A["Analytics consumer pool"]
    A --> R["Highly available / partitioned Redis"]
```

Scale components independently based on observed bottlenecks. A heavily watched stream can create a Redis hot key even when Kafka records distribute well by user ID. Possible future solutions include sharded counters and periodic aggregation, trading immediate consistency for write throughput.

## 10. Fault tolerance and recovery

| Failure | Expected behavior / limitation |
| --- | --- |
| One Kafka broker unavailable | If remaining replicas are healthy, leader election and quorum can allow writes to continue after a transient interruption |
| Two Kafka brokers unavailable | Controller majority lost and minimum ISR cannot be met; safe acknowledged writes unavailable |
| Stream Service instance stops | Other registered instances may serve requests after discovery/cache convergence; transient failures possible |
| Analytics consumer stops | Other group members can acquire partitions; uncommitted records may be processed again |
| All analytics consumers stop | Kafka may retain incoming events subject to configured retention, capacity and cluster health; lag grows |
| Redis unavailable | Analytics writes/reads are impaired; replay safety depends on actual error and offset-commit handling |
| MediaMTX stops | Live video unavailable; Kafka itself is not a fallback video server |
| Gateway or Eureka stops | Current single-instance deployment has availability limitations; cached registry behavior may temporarily help discovery |

Kafka logs are not unlimited. Retention policies, disk capacity, throughput and recovery rate constrain how long a consumer can remain offline without data loss.

## 11. CAP and durability discussion

With a network partition, a design that requires a controller majority and minimum ISR prioritizes correct, coordinated metadata and acknowledged write durability over accepting all writes. The actual guarantees depend on operation, configuration and failure condition. Replication factor three alone does not imply guaranteed availability or zero data loss.

All three local brokers share one machine; this demonstrates logical cluster behavior but not independent-host fault tolerance.

## 12. Observability and verified results

| Metric / experiment | Observed local result |
| --- | --- |
| HTTP event load | 1,000 successful, zero failed, five concurrent requests |
| Throughput | 243.88 events/s |
| Mean API latency | 20.44 ms |
| Partition event distribution | 318 / 341 / 341 |
| End-to-end test | Seven events published, API and Redis statistics matched |
| Duplicate event test | Two records with same event ID, one counted LIKE |
| Discovery/load balancing | Two Stream Service instances served alternating requests |
| Consumer rebalancing | One member owned all three partitions; adding another redistributed them |
| Live video | Local OBS-to-MediaMTX HLS playback confirmed |

Record broker CPU, memory, ISR changes, consumer lag, p95/p99 latency, error rate, throughput and recovery time during future controlled experiments. API performance does not establish maximum Kafka throughput or video viewer capacity.

## 13. Scope and outstanding work

- Document actual class-level details in LLD.md.
- Validate pause/resume, full consumer outage and offset recovery.
- Measure single-broker failover and recovery duration.
- Compare throughput and latency across producer/consumer configurations.
- Evaluate deduplication retention and Redis failure recovery.
- Keep operational endpoints restricted to trusted environments.
- Production deployment, CDN, multi-host redundancy, automated scaling, authentication and production observability remain future design considerations.
- No user service, payment service, or DLT is added to this local project.

## 14. Interview summary

StreamScale separates video delivery from interaction processing. OBS and MediaMTX handle real live video, while Spring Boot services publish viewer events to a three-broker Kafka cluster. The analytics service consumes partitioned events and updates shared Redis statistics with event-ID deduplication. Eureka and API Gateway demonstrate dynamic discovery and horizontal API scaling. Kafka consumer groups demonstrate partition-based parallelism and rebalancing. The project validates these distributed-system concepts locally, while a hypothetical capacity model shows how to reason about production scale without claiming untested throughput.
