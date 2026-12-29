# StreamScale — Low-Level Design
## 1. Scope and evidence
This design is based on the source snippets, configuration and test output shared during development. It is not a fresh inspection of the entire repository. Exact class names and method signatures not shown in the supplied snippets are described by responsibility rather than asserted as existing code. Code examples are explanatory, not replacements for working project files.
## 2. Application layout

| Module | Classes or responsibilities | Port |
|---|---|---|
| discovery-server | Spring Boot application with Eureka Server | 8761 |
| api-gateway | GatewayConfig, RouteLocator, service discovery/load balancing | 8080 |
| stream-service | StreamEventController, KafkaProducerService, InstanceController, event DTOs/enums, static index and monitor pages | 8081 / optional 8083 |
| analytics-service | StreamEventConsumer, AnalyticsService, KafkaMonitoringController, KafkaMonitoringService, StreamEvent, StreamStatistics, EventType | 8082 / optional additional instances |

The two business services communicate through Kafka; the gateway routes HTTP requests and does not publish the application's Kafka events itself.

## 3. Producer service
### Where to look
- `backend/stream-service/src/main/java/org/example/streamservice/controller/`
- `backend/stream-service/src/main/java/org/example/streamservice/service/`
- `backend/stream-service/src/main/java/org/example/streamservice/dto/`
- `backend/stream-service/src/main/resources/application.properties`

### Class responsibilities
| Responsibility | Explanation |
|---|---|
| Stream event controller | Accept POST /api/streams/events, validate input, delegate to producer |
| KafkaProducerService | Construct application record, assign event ID/timestamp if required, serialize JSON, publish to topic with userId key |
| KafkaTemplate | References the producer factory and bridges Java calls to the underlying Kafka producer |
| InstanceController | GET /api/streams/instance identifies the instance through its configured application name and port |
| EventType | JOIN, LEAVE, LIKE, COMMENT, SHARE |

Request example:
```json
{"userId":"USER-101","streamId":"LIVE-01","eventType":"LIKE","message":"Nice stream"}
```
Observed response shape:
```json
{"eventId":"<UUID>","topic":"live-events","partition":0,"offset":19414,"status":"PUBLISHED"}
```
The partition/offset above illustrate the response shape. Kafka assigns actual values.

The record model carries eventId, userId, streamId, eventType, message and timestamp. Producer acknowledgement must complete before the service reports a successful acknowledged publish. A conceptual invocation is:
```java
// Illustrative; adapt to actual class and error-handling conventions.
kafkaTemplate.send(topic, userId, jsonPayload);
```
send returns a future. Acknowledged publication needs successful completion of that future; returning immediately after calling send does not prove broker acceptance. Observe timeout behavior and distinguish a definite failure from an unknown delivery outcome. A repeated HTTP submission may generate a new event ID even when producer retry idempotence is enabled.

## 4. Consumer and Redis
### Actual shared DTOs
```java
public record StreamEvent(
    String eventId, String userId, String streamId,
    EventType eventType, String message, java.time.Instant timestamp
) {}

public record StreamStatistics(
    String streamId, long activeViewers, long totalJoins,
    long totalLeaves, long totalLikes, long totalComments,
    long totalShares, long totalEvents
) {}
```
These two records belong in separate Java files in the analytics DTO package.

### StreamEventConsumer
The supplied source uses @Component, @Slf4j, @RequiredArgsConstructor and @KafkaListener(topics = "${app.kafka.topic}"). It receives ConsumerRecord<String, String>, logs key/partition/offset, parses with Jackson ObjectMapper, skips old console events containing event instead of eventType, validates required fields, and passes a StreamEvent to AnalyticsService.processEvent(event).

### AnalyticsService
Responsibility: update persistent shared statistics, deduplicating by event ID. Redis keys:
- `streamscale:stream:<streamId>:stats` — hash of counters.
- `streamscale:stream:<streamId>:processed` — set of processed IDs.

Logical counter changes (verify the exact JOIN/LEAVE/session policy in the current code):

| Event | Typical update |
|---|---|
| JOIN | totalJoins +1; activeViewers +1 subject to session rules |
| LEAVE | totalLeaves +1; activeViewers -1 subject to nonnegative/session rules |
| LIKE | totalLikes +1 |
| COMMENT | totalComments +1 |
| SHARE | totalShares +1 |
| Any newly processed event | totalEvents +1 |
| Duplicate ID | No counter change |

Illustrative atomic Redis logic:
```text
Validate event and all update conditions
If processed set already contains eventId:
    return duplicate
Apply event-specific counters and totalEvents increment
Record eventId in processed set
Return applied
```
Execute the check and mutations in one atomic Redis operation, such as a Lua script; separate check-then-increment calls are racy across instances. Redis scripts are isolated from other commands but do not automatically roll back writes if a later command errors, so validate inputs/types before mutations. Dedup state and statistics should share a suitable key-slot strategy if moving to Redis Cluster. TTL and eviction must be designed to avoid premature loss of deduplication; avoid assuming unbounded sets are safe.

## 5. End-to-end sequence
```mermaid
sequenceDiagram
    participant UI as Viewer
    participant G as Gateway
    participant C as StreamEventController
    participant P as KafkaProducerService
    participant K as Kafka
    participant L as StreamEventConsumer
    participant A as AnalyticsService
    participant R as Redis
    UI->>G: POST /api/streams/events
    G->>C: Route to selected instance
    C->>P: Validated event request
    P->>K: Publish keyed JSON
    K-->>P: Acknowledgment / partition / offset
    P-->>UI: PUBLISHED via controller + gateway
    K->>L: Poll records
    L->>A: processEvent
    A->>R: Atomic dedup and stats update
    R-->>A: Applied or duplicate
    Note over L,K: Commit offsets after successful batch processing
    UI->>G: GET /api/analytics/{streamId}
    G->>A: Analytics read via controller
    A->>R: HGETALL equivalent
    R-->>UI: Counters via API
```
Redis update before offset commit makes a replay possible after an abrupt consumer crash. Deduplication suppresses the repeated event if its ID is retained. If offsets are committed while Redis failed to persist the update, analytics may be incomplete. Inspect actual listener error handler and retry behavior; DLT is deliberately omitted.

## 6. Configuration by module
| Module | Properties and role |
|---|---|
| Stream | spring.kafka.bootstrap-servers (three host ports), key/value StringSerializer, acks=all, enable.idempotence=true |
| Stream optimization | batch-size=32768, linger.ms=5, buffer-memory=33554432, compression-type=lz4, max.in.flight.requests.per.connection=5, request.timeout.ms=30000, delivery.timeout.ms=120000, max.block.ms=10000 |
| Analytics | same bootstrap servers, StringDeserializer, group.id=stream-analytics-group |
| Analytics optimization | enable-auto-commit=false, listener.ack-mode=batch, max-poll-records=100, max.poll.interval.ms=300000, fetch-min-size=1B, fetch-max-wait=500ms, concurrency=3 baseline |
| Both clients | app.kafka.topic=live-events, own application name/port, Eureka server URL and unique instance ID |
| Gateway | lb://stream-service and lb://analytics-service routes; Eureka client and Spring Cloud LoadBalancer |
| Discovery | @EnableEurekaServer, standalone 8761, no self-registration or registry fetch for a standalone server |
| Redis | Analytics connects using its configured Redis host/port |

Spring Boot dependency management manages Boot artifacts; Spring Cloud BOM manages compatible Cloud dependency versions. Keep compatible release trains. The project used Boot 3.5.x and Cloud 2025.0.x. Avoid duplicate property definitions because the effective value can differ from the intended one.

## 7. HTTP routing
- POST /api/streams/events → stream service.
- GET /api/streams/instance → stream service.
- GET /api/analytics/{streamId} → analytics.
- GET /api/kafka/cluster, /lag, /consumer/status → analytics monitoring.
- POST /api/kafka/consumer/pause and /resume → local listener control (verify exact routes in controller).
- /, /index.html, /monitor.html → stream service static resources if configured.

Gateway resolves lb:// names to available registry instances and selects an instance. A registered instance is not proof that every dependency is healthy. Status 503 may indicate no service instance is available to the load balancer. Direct HTTP 404 means the requested route or mapping is not found; inspect controller mappings and gateway path predicates.

## 8. Kafka monitoring
KafkaMonitoringService can use Kafka AdminClient to read broker metadata, topic descriptions, latest offsets and group offset positions; controller publishes JSON for monitor.html. The listener registry provides instance-specific listener lifecycle controls. Monitor must distinguish a stale/unavailable result from a legitimate zero backlog. With several analytics instances, route pause/resume directly to the intended instance or explicitly implement group-wide control.

Consumer lag is normally computed per partition as log-end offset minus committed next offset. If a group has no committed offset, report unknown or use an explicitly defined reset-policy baseline; do not silently assign zero.

## 9. Concurrency and scaling
Kafka group members = sum of active listener concurrency across instances. With 3 partitions and 2 instances each configured with concurrency=3, six member threads can exist, but at most three own partitions. For learning, use concurrency=1 per instance and observe 1, 2, 3, then 4 instances. All instances must share the same group ID and Redis state.

Same user ID typically selects the same partition while partitioning strategy/count are unchanged. Different users can generate concurrent events. A stream-wide Redis counter can be a hot key; adding Kafka consumers alone does not eliminate that bottleneck.

## 10. Error behavior and pending implementation checks
- Validate request body and event type at producer boundary.
- Validate application events again before analytics processing.
- Do not treat malformed records as successful business processing without an explicit error policy.
- Handle future timeouts without claiming known non-delivery.
- Make Redis update failure observable; inspect Spring Kafka retry/recovery settings before claiming no loss.
- Keep operational controls restricted to local/trusted use.
- Verify duplicate handling after restart and the behavior of expired dedup records.
- Confirm viewer count session/reconnect semantics before production use.
- Verify exact package, class and property names against repository before using this as code reference.
