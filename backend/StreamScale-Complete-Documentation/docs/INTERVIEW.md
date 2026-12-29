# StreamScale — Interview Revision Notes

## 1. 60-second introduction
I built StreamScale, a Java Spring Boot learning project demonstrating real live video delivery and Kafka-based viewer event processing. OBS sends video to MediaMTX, which serves HLS playback. Viewer interactions are published by Stream Service to a three-broker KRaft Kafka cluster. Analytics Service consumes events using a consumer group and stores live statistics in Redis with event-ID deduplication. Eureka and Spring Cloud Gateway demonstrate service discovery and API load balancing. I verified partition assignments, consumer rebalancing, end-to-end analytics and duplicate handling. In one local workload of 1,000 events, five concurrent HTTP requests achieved 243.88 events per second with zero failed requests and 20.44 ms mean API latency. That is a measured local API workload, not production video capacity.

## 2. Kafka fundamentals
| Question | Strong answer |
|---|---|
| Why Kafka here? | Decouple interaction ingestion from analytics, buffer bursts, process events asynchronously and make replay possible while retained. |
| Is Kafka serving live video? | No. OBS/MediaMTX/HLS deliver video; Kafka handles joins, likes, comments, shares and leaves. |
| Topic vs partition? | A topic is a logical event stream. Partitions are ordered logs that enable parallelism. |
| Leader vs follower? | The leader manages writes; followers replicate its log and eligible replicas can take over after leader loss. |
| What is ISR? | Replicas currently considered in sync, normally including the leader. RF is the configured replica count; ISR is dynamic. |
| Why KRaft? | Kafka metadata is managed using its own controller quorum, without ZooKeeper. Partition leaders and controller roles are distinct. |
| Why three brokers? | To demonstrate replicated partitions and majority quorum; broker count does not equal partition count. |
| What does acks=all mean? | Leader waits for all current ISR acknowledgements while min ISR requirements are met; not necessarily every configured replica. |
| Why two broker failures block writes? | Three controllers need a majority of two; with only one broker, min ISR=2 also cannot be met. |
| Can we reduce min ISR to 1? | It weakens write durability if writes become possible; it does not restore a lost KRaft majority. |
| How to choose a key? | userId supports per-user partition ordering and distributes users, but change in partition count can remap keys. |
| What is offset? | Position of a record in one partition. A committed consumer offset commonly represents the next position to read. |
| What is the offset limit? | Kafka offsets are signed 64-bit positions, not a practical retention quota. Disk, retention, traffic and recovery rate determine capacity. |
| What is lag? | Log-end offset minus committed next offset, for each partition where offsets are defined. |
| Is Kafka globally ordered? | No; ordering is per partition. |
| Does consumer read delete a message? | No. Records remain according to retention/compaction policies. |

## 3. Producer & consumer internals
- KafkaTemplate.send typically serializes through configured serializers, buffers/batches records, selects partition and returns a future; acknowledgement completes it.
- batch.size: upper target batch size per partition; linger.ms: wait window for batching; compression: reduce transmitted/stored bytes at CPU cost; buffer.memory: producer buffering budget.
- acks and retries trade safety, throughput and latency. Producer idempotence prevents certain duplicate appends caused by producer retries; it is not business-level deduplication.
- max.poll.records limits records returned per poll, not fetch bytes; fetch.min.bytes/fetch.max.wait trade latency for batching.
- max.poll.interval.ms constrains delay between polls; long processing can trigger group membership changes.
- Spring listener concurrency creates multiple consumer threads per application instance. Kafka assigns partitions to group members.
- Offset commits are progress checkpoints. If Redis processing finishes but the consumer crashes before commit, Kafka may redeliver.
- Consumer pause normally pauses record delivery while the listener remains in the group; stopping a member can cause reassignment.

### Common scenario
3 partitions, 2 instances, concurrency 3 each → 6 consumer members, at most 3 owning partitions. Extra members are idle for this topic. For 1/2/3/4 member demonstrations, set concurrency=1 in each instance. Adding partitions may change per-key mapping and ordering assumptions.

## 4. Redis and delivery guarantees
Q: Why not store analytics in each JVM?
A: Multiple instances would have different counters and process restarts lose in-memory state. Shared Redis lets all instances use the same state.

Q: Why use Lua/atomic operation?
A: Separate check of event ID and counter increment can race. A single atomic operation helps avoid duplicate application effects with concurrent consumers. Lua is not an automatic rollback transaction; validate operations first.

Q: Exactly-once?
A: Do not claim end-to-end exactly once. Producer idempotence, at-least-once-style replay and Redis event-ID deduplication solve different concerns. Deduplication state must survive and be retained long enough; distinct event IDs can still represent the same user action.

Q: Eventual consistency?
A: API PUBLISHED confirms accepted Kafka write, not that analytics has finished. Statistics can lag while consumer processes records.

Q: Redis hot key?
A: Many viewers of one stream can target the same statistics hash. Consider partitioned counters and periodic aggregation if measurement shows that bottleneck, trading immediate visibility against throughput.

## 5. Microservices
- Eureka: service registration and discovery by logical application name. Services send heartbeats; registry updates and cached discovery can be delayed.
- Gateway: entry point and route predicates. lb://stream-service selects an available registered instance using Spring Cloud LoadBalancer; Eureka itself is the registry, not the request proxy.
- Horizontal scale: add instances; vertical scale: increase hardware per instance.
- 503: possible when no discoverable service instance is available. 404: requested route not found; diagnose paths and controller mappings.
- Maven BOM: coordinates dependency versions across compatible libraries. Boot parent and Cloud BOM have separate roles.
- Externalized configuration: properties/environment/command-line overrides let instances share code but use different ports and settings.
- A downstream Kafka or Redis failure does not automatically remove a registered instance; evaluate readiness and health.

## 6. System design questions
Q: Design for 1 million viewers.
A: Clarify video bitrate, concurrent viewers, interaction frequency, peaks and target latency. Separate media and event planes. Use regional media ingest, adaptive bitrate, origin/CDN edge distribution; use scaled gateway/producer pool, multi-host Kafka, analytics pool and shared highly available storage for interactions. Those production additions are proposed, not implemented.

Q: How much event traffic?
A: If 1 million viewers generate one interaction every 10 seconds, average 100,000 events/s. At 500 B per event this is 50 MB/s logical payload; RF=3 implies about 150 MB/s aggregate replica payload before compression/overheads. At 3 Mbps average video bitrate, aggregate viewer media traffic is 3 Tbps, not Kafka load. All are assumptions.

Q: How many partitions?
A: Benchmark sustainable rate per partition for given record size, durability and hardware. Example 5,000 events/s/partition gives 20 minimum for 100,000 events/s, then plan headroom. Do not claim 5,000 is a Kafka limit.

Q: CAP and availability?
A: With lost controller majority and insufficient ISR, safe acknowledged writes fail rather than accepting uncoordinated writes. Actual behavior is operation/configuration-specific. Three containers on a laptop do not give independent-host HA.

Q: What fails when Redis goes down?
A: Analytics state update/read are impaired; examine retry and commit behavior. Kafka can retain events only within configured storage and retention. Don't reset offsets casually.

Q: Why not add payments or user microservices?
A: They do not improve the core learning goal of Kafka, media delivery and distributed event analytics. Keep scope small.

## 7. What was actually tested?
- A 7-event sequence through gateway → Kafka → analytics → Redis returned expected counters.
- Same record ID published twice; stats counted one LIKE.
- Gateway alternated between stream-service instances on 8081/8083.
- Consumer membership redistributed partitions from one to two members.
- Local workload 1,000 events: 243.88 events/s, mean 20.44 ms, 0 failed HTTP requests.
- Local HLS video played.
- Two broker loss made event path unavailable.
- Single-broker controlled measurements, abrupt crash, comparative throughput, and all-consumer outage recovery require further evidence.

## 8. Practice without notes
1. Draw both video and event planes in 90 seconds.
2. Explain one LIKE from browser through Redis, identifying where an offset is generated and committed.
3. Explain why three consumers can process three partitions, and why a fourth is idle.
4. Describe failure when one broker stops versus when two stop.
5. Explain duplicate event IDs vs producer idempotence.
6. Work through 100k events/s capacity estimation and identify assumptions.
7. Explain one actual bug: 503 before service registration, and how Eureka plus client config resolved it.
8. Show the measured load result and explain what it does not prove.

## 9. Resume-safe summary
StreamScale | Java 21, Spring Boot, Kafka, Redis, Spring Cloud, Docker, OBS, MediaMTX
- Built an event-driven live-stream interaction platform with a three-broker KRaft cluster, partitioned event processing, shared Redis analytics and event-ID deduplication.
- Demonstrated dynamic service discovery, gateway load balancing, horizontal instance scaling, consumer rebalancing and end-to-end event validation.
- Measured 1,000 local HTTP event requests at 243.88 events/s with zero failed requests in a five-concurrency run.
