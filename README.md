http://localhost:8081/monitor.html?utm_source=chatgpt.com
http://localhost:8082/api/kafka/consumer/status?utm_source=chatgpt.com

## Microservices Architecture

StreamScale follows an event-driven microservices architecture using
Spring Boot, Apache Kafka, Redis, OBS Studio and MediaMTX.

The application separates live video delivery from real-time viewer
engagement event processing.

### System Architecture

```mermaid
flowchart TD
    OBS[OBS Studio] -->|RTMP| M[MediaMTX]
    M -->|HLS Video Streaming| F[StreamScale Frontend]

    F -->|JOIN, LIKE, COMMENT, LEAVE| S[Stream Service - 8081]

    S -->|Produce Events| K

    subgraph K[Kafka Cluster]
        B1[Broker 1]
        B2[Broker 2]
        B3[Broker 3]
        B1 <-->|Replication| B2
        B2 <-->|Replication| B3
        B3 <-->|Replication| B1
    end

    K -->|Consume Events| A[Analytics Service - 8082]
    A -->|Atomic Updates| R[(Redis)]
    R -->|Read Statistics| A
    A -->|Real-Time Statistics| F
```

## Microservices Overview

| Service | Port | Responsibility |
|---------|------|----------------|
| Stream Service | 8081 | Produces viewer engagement events to Kafka |
| Analytics Service | 8082 | Consumes events and maintains real-time analytics |

## 1. Stream Service - Kafka Producer

The Stream Service receives viewer engagement events through REST APIs
and publishes them to the Kafka cluster.

### Working Flow

```mermaid
flowchart TD
    A[Frontend Request] --> B[REST Controller]
    B --> C[Request Validation]
    C --> D[Generate Unique Event ID]
    D --> E[Kafka Producer Service]
    E --> F[Message Serialization]
    F --> G[Partition Selection using User ID]
    G --> H[Record Accumulator and Batching]
    H --> I[Compression]
    I --> J[Kafka Partition Leader]
    J --> K[Replica Acknowledgement]
    K --> L[API Response with Partition and Offset]
```

### Key Features

- REST API-based event publishing
- Unique event ID generation
- Key-based partition distribution
- Partition-level message ordering
- Producer batching and compression
- Idempotent producer configuration
- Acknowledgement from in-sync replicas
- Partition and offset tracking

### Producer Configuration

| Configuration | Value |
|---------------|-------|
| Acknowledgement | all |
| Idempotence | Enabled |
| Batch Size | 32 KiB |
| Linger | 5 ms |
| Buffer Memory | 32 MiB |
| Compression | LZ4 |
| Max In-Flight Requests | 5 |
| Delivery Timeout | 120 seconds |

## 2. Analytics Service - Kafka Consumer

The Analytics Service consumes viewer engagement events from Kafka,
processes them and maintains shared analytics statistics in Redis.

### Working Flow

```mermaid
flowchart TD
    A[Kafka Topic: live-events] --> B[Consumer Group]
    B --> C1[Consumer 1]
    B --> C2[Consumer 2]
    B --> C3[Consumer 3]

    C1 --> D[Deserialize and Validate Event]
    C2 --> D
    C3 --> D

    D --> E[Redis Lua Script]
    E --> F{Event Already Processed?}

    F -->|Yes| G[Skip Duplicate Event]
    F -->|No| H[Update Stream Statistics]

    H --> I[Store Processed Event ID]
    I --> J[Successful Processing]
    G --> J
    J --> K[Commit Kafka Offset]

    H --> R[(Redis Shared State)]
    R --> L[Analytics REST API]
    L --> M[Frontend Dashboard]
```

### Key Features

- Consumer group-based event processing
- Parallel consumption across partitions
- Horizontal scaling
- Consumer group rebalancing
- Redis-based shared analytics state
- Atomic statistics updates using Lua scripts
- Idempotent event processing
- Consumer lag monitoring
- Consumer pause and resume
- Kafka offset management

### Consumer Configuration

| Configuration | Value |
|---------------|-------|
| Consumer Group | stream-analytics-group |
| Consumer Concurrency | 3 |
| Auto Commit | Disabled |
| Acknowledgement Mode | BATCH |
| Maximum Poll Records | 100 |
| Maximum Poll Interval | 300 seconds |
| Fetch Minimum Size | 1 byte |
| Fetch Maximum Wait | 500 ms |

## Kafka Cluster Configuration

| Property | Value |
|----------|-------|
| Kafka Mode | KRaft |
| Number of Brokers | 3 |
| Topic | live-events |
| Partitions | 3 |
| Replication Factor | 3 |
| Minimum In-Sync Replicas | 2 |
| Broker Failure Tolerance | 1 broker under healthy replication |

## System Design Concepts

- Event-Driven Architecture
- Asynchronous Communication
- Distributed Data Processing
- Horizontal Scaling
- High Availability
- Fault Tolerance
- Leader Election
- Data Replication
- Consumer Group Rebalancing
- At-Least-Once Processing
- Idempotent Consumers
- Eventual Consistency
- Backpressure and Consumer Lag
- Shared Distributed State

## Performance Testing

Initial local load test results:

| Metric | Result |
|--------|--------|
| Total Events | 1,000 |
| Concurrent HTTP Requests | 5 |
| Successful Requests | 1,000 |
| Failed Requests | 0 |
| Success Rate | 100% |
| Throughput | 243.88 events/sec |
| Average API Latency | 20.44 ms |

These results represent an initial HTTP-based load test on a local
development environment, not the maximum throughput of Apache Kafka.


