# StreamScale — Test Plan and Evidence

## Test environment
Local Windows PowerShell, Docker Compose, Kafka 4.1.2 with three combined KRaft brokers/controllers, topic live-events, 3 partitions, RF=3, min ISR=2; Redis, Eureka, Gateway, Stream Service, Analytics Service. Commands run from the repository root unless noted. Tests are manual and intended for a disposable/local learning environment, never production. Use fresh stream IDs. Do not delete volumes, reset offsets or flush Redis.

## 1. Historical results (observed, not rerun for this document)

| ID | Scenario | Evidence/result |
|---|---|---|
| T01 | End-to-end | E2E-20261229174058, 7 acknowledged records, partition 0 offsets 19414–19420; stats: joins=1, leaves=1, likes=3, comments=1, shares=1, active=0, total=7; Redis matched API |
| T02 | Duplicate event ID | DUPLICATE-20261229174257: same LIKE record published twice, stats totalLikes=1 and totalEvents=1 |
| T03 | HTTP workload | 1000 successes, 0 failures, 5 concurrent requests, 243.88 events/s, mean 20.44 ms; partition distribution 318/341/341 |
| T04 | Producer load balancing | Gateway responses alternated 8081 and 8083 |
| T05 | Rebalance | One member owned P0/P1/P2; adding second member redistributed partitions 2+1 |
| T06 | Local video | OBS published H264/audio to MediaMTX, HLS playback confirmed |
| T07 | Two broker loss | Kafka event path became unavailable; no measured recovery duration |
| T08 | Single broker failover | Pending controlled verification |
| T09 | Full consumer outage and recovery | Pending |
| T10 | Pause/resume lag | Pending recorded measurement |
| T11 | Comparative load/latency and concurrent playback | Pending |
| T12 | Abrupt crash and replay | Pending; needs safe failure injection and verification |

## 2. Pre-flight checks
```powershell
docker ps
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic live-events
docker exec streamscale-redis redis-cli ping
Invoke-RestMethod "http://localhost:8080/api/streams/instance"
```
Verify Eureka at http://localhost:8761/, all brokers running, Kafka displays 3 ISR members per partition, Redis PONG and application routes available. Check the group:
```powershell
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group stream-analytics-group
```

## 3. Repeatable end-to-end test
Define helper functions in one PowerShell window:
```powershell
function New-TestStreamId([string]$Prefix) {
    return "$Prefix-$([guid]::NewGuid().ToString('N'))"
}
function Send-ViewerEvent([string]$StreamId, [string]$EventType, [string]$UserId = "TEST-USER-01") {
    $body = @{
        userId = $UserId
        streamId = $StreamId
        eventType = $EventType
        message = "StreamScale learning test"
    } | ConvertTo-Json
    Invoke-RestMethod -Uri "http://localhost:8080/api/streams/events" -Method POST -ContentType "application/json" -Body $body -TimeoutSec 150 -ErrorAction Stop
}
function Wait-Statistics([string]$StreamId, [long]$ExpectedEvents, [int]$TimeoutSeconds = 60) {
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
    do {
        $stats = Invoke-RestMethod "http://localhost:8080/api/analytics/$StreamId" -ErrorAction Stop
        if ($stats.totalEvents -ge $ExpectedEvents) { return $stats }
        Start-Sleep -Seconds 1
    } while ([DateTime]::UtcNow -lt $deadline)
    throw "Timed out waiting for $ExpectedEvents events on $StreamId"
}
```

```powershell
$id = New-TestStreamId "E2E"
foreach ($eventType in @("JOIN","LIKE","LIKE","LIKE","COMMENT","SHARE","LEAVE")) {
    Send-ViewerEvent $id $eventType
}
$s = Wait-Statistics $id 7
$s
if ($s.activeViewers -ne 0 -or $s.totalJoins -ne 1 -or
    $s.totalLeaves -ne 1 -or $s.totalLikes -ne 3 -or
    $s.totalComments -ne 1 -or $s.totalShares -ne 1 -or
    $s.totalEvents -ne 7) { throw "Unexpected end-to-end statistics" }
docker exec streamscale-redis redis-cli HGETALL "streamscale:stream:${id}:stats"
```
Pass: expected six counter values and total events match, Redis agrees. Acknowledge Kafka write separately from analytics completion.

## 4. Repeatable duplicate test
```powershell
$id = New-TestStreamId "DUP"
$eventId = [guid]::NewGuid().ToString()
$event = @{
    eventId = $eventId
    userId = "TEST-USER-01"
    streamId = $id
    eventType = "LIKE"
    message = "Duplicate test"
    timestamp = [DateTime]::UtcNow.ToString("o")
} | ConvertTo-Json -Compress
@("TEST-USER-01:$event","TEST-USER-01:$event") |
    docker exec -i streamscale-kafka-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-1:19092 --topic live-events --producer-property acks=all --property parse.key=true --property key.separator=:
if ($LASTEXITCODE -ne 0) { throw "CLI publish failed" }
```
Wait until consumer logs/offsets show processing of both records before checking:
```powershell
Invoke-RestMethod "http://localhost:8080/api/analytics/$id"
docker exec streamscale-redis redis-cli SISMEMBER "streamscale:stream:${id}:processed" $eventId
```
Expected: totalEvents=1, totalLikes=1, processed membership=1 if that set is used. This is an application effect check, not a Kafka exactly-once guarantee.

## 5. All-consumers-offline recovery (next recommended test)
1. Confirm group lag is zero and all producer instances and infrastructure are healthy.
2. Gracefully stop every Analytics Service process using Ctrl+C in its running Maven terminal. Do not stop stream-service, Kafka, Redis or gateway.
3. Publish 20 LIKE events for a fresh stream with the helper.
```powershell
$recoveryId = New-TestStreamId "RECOVERY"
1..20 | ForEach-Object { Send-ViewerEvent $recoveryId "LIKE" }
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group stream-analytics-group
```
4. Verify acknowledged publishes and backlog. If other producers are active, group-wide lag may include additional records.
5. Start analytics again in a separate terminal:
```powershell
mvn -f backend/analytics-service/pom.xml spring-boot:run
```
6. Wait for registration and assignment, then:
```powershell
Wait-Statistics $recoveryId 20
docker exec streamscale-redis redis-cli HGETALL "streamscale:stream:${recoveryId}:stats"
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group stream-analytics-group
```
Pass: totalEvents=20 and totalLikes=20, backlog drains to zero if no additional workload. Record recovery time, number of acknowledged records and any errors. This proves buffered event processing after a graceful outage for this scenario, not an abrupt crash or loss of Redis state.

## 6. Pause/resume and lag
Use only one analytics instance for this test or control each intended instance separately. Pause through the monitor or the confirmed pause endpoint, wait until actual paused status is reported, publish 20 events for a fresh stream, observe committed offset vs log-end offset. Resume and check all 20 processed with lag returning to zero after traffic stops. Record the sample timestamps. Always resume even if the test failed.

## 7. One-broker fault test
Only when all three ISR members are healthy:
```powershell
docker stop streamscale-kafka-3
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic live-events
```
Wait briefly for election and metadata convergence. Send fresh events, record success/failure and latency; compare actual leaders and ISR with baseline. If no healthy two-replica ISR remains, writes must not be assumed available. Restore in all cases:
```powershell
docker start streamscale-kafka-3
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic live-events
```
Wait for full ISR before another fault experiment. Acknowledged writes should eventually continue if quorum, partition leader and at least two ISR are available. Transient request failures are possible. Measure recovery instead of assuming it is instantaneous.

Optional two-broker experiment: only on disposable local data, after single-broker recovery is verified, stop brokers 2 and 3, test a bounded publish, observe unavailable writes, restore both immediately, verify quorum and full ISR. Do not change acks/min ISR to hide failure. Avoid concluding that OBS video must stop; media is a separate path.

## 8. Scaling and throughput
- Gateway routing: use GET /api/streams/instance 20 times while two stream instances are registered. Record responses by port; stop one gracefully, wait for registry/cache update, retry.
- Consumer group: run analytics with concurrency=1 per instance, add members from 1 to 4 using unique ports and identical group ID; inspect --members --verbose. Maximum 3 active members for 3 partitions. Stop extra instances after the experiment.
- Benchmark 1k events with concurrency 1, 5 and 10 under consistent settings, same machine and fresh stream IDs. Repeat runs; record successful API requests, failures, mean and percentile latency if available, elapsed seconds, consumer lag and Redis counters.
- Compare producer and consumer service scaling separately. Verify OBS playback independently during event workload; simulated HTTP interactions are not simulated video viewers.

## 9. Evidence template
| Test | Date | Configuration | Expected | Actual | Pass/Fail | Screenshot or log |
|---|---|---|---|---|---|---|
| T08 | | | | | | |
| T09 | | | | | | |
| T10 | | | | | | |
| T11 | | | | | | |
| T12 | | | | | | |

Capture timestamps and commands, redact any secrets, and retain output under docs/evidence if desired. Do not report a test as passed without observed evidence.
