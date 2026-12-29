# StreamScale — Local Operations Runbook

Use the existing code and configuration. Run from repository root in Windows PowerShell. This is local learning infrastructure; no actual AWS deployment is claimed.

## Start
```powershell
foreach ($name in @("kafka","redis","mediamtx")) {
    Push-Location "infrastructure/$name"
    try {
        docker compose up -d
        if ($LASTEXITCODE -ne 0) { throw "Failed to start $name" }
        docker compose ps
    } finally { Pop-Location }
}
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic live-events
docker exec streamscale-redis redis-cli ping
```
If topic is genuinely missing (not merely unavailable), create it:
```powershell
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --create --if-not-exists --topic live-events --partitions 3 --replication-factor 3 --config min.insync.replicas=2
```
In separate terminals, start discovery first, wait for it, then business services, then gateway:
```powershell
mvn -f backend/discovery-server/pom.xml spring-boot:run
mvn -f backend/stream-service/pom.xml spring-boot:run
mvn -f backend/analytics-service/pom.xml spring-boot:run
mvn -f backend/api-gateway/pom.xml spring-boot:run
```
Each line runs a foreground process; use four terminals, not one sequential paste. Eureka: http://localhost:8761/. Gateway UI: http://localhost:8080/. Monitor: http://localhost:8080/monitor.html. OBS custom RTMP server rtmp://localhost:1935, stream key live; playback http://localhost:8888/live/. Check configured paths if these differ.

## Scaling
Optional Stream Service instance:
```powershell
mvn -f backend/stream-service/pom.xml spring-boot:run "-Dspring-boot.run.arguments=--server.port=8083"
```
For consumer learning, restart baseline analytics with concurrency=1 and then start a second instance separately:
```powershell
mvn -f backend/analytics-service/pom.xml spring-boot:run "-Dspring-boot.run.arguments=--server.port=8082 --spring.kafka.listener.concurrency=1"
mvn -f backend/analytics-service/pom.xml spring-boot:run "-Dspring-boot.run.arguments=--server.port=8084 --spring.kafka.listener.concurrency=1"
```
Both need unique Eureka IDs, identical group ID and shared Redis. Inspect:
```powershell
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group stream-analytics-group --members --verbose
```

## Diagnose
| Symptom | Check |
|---|---|
| No POM / no spring-boot plugin | Run from actual module or use mvn -f path/to/pom.xml |
| JUnit/SpringBootTest missing | Check spring-boot-starter-test test dependency |
| Unmanaged Eureka dependency | Cloud BOM in dependencyManagement, compatible Boot/Cloud versions |
| 503 via gateway | Eureka clients UP, correct service-name routes, cache convergence |
| 404 via gateway | Direct service endpoint, mappings and predicates |
| Dashboard blank | DevTools network and console, monitoring API response, CORS if crossing ports |
| Kafka timeout | docker ps, correct advertised listeners, full ISR, controller majority |
| Consumer not updating | group member assignments, lag, listener logs, event shape, Redis ping |
| Redis HGETALL empty | Use exact streamId, scan keys, check consumer processed event |
| Video playback broken | OBS publishing path, MediaMTX logs, HLS URL, port mapping |
| Slow machine | docker stats --no-stream; stop unused optional JVM instances |

Useful commands:
```powershell
docker stats --no-stream
docker logs streamscale-mediamtx --tail 30
docker exec streamscale-redis redis-cli --scan
docker exec streamscale-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group stream-analytics-group
```

## Stop without deliberately removing containers or volumes
Stop OBS streaming. Ctrl+C each Maven terminal (gateway, stream, analytics, discovery), including extra instances. Then:
```powershell
foreach ($name in @("mediamtx","redis","kafka")) {
    Push-Location "infrastructure/$name"
    try { docker compose stop } finally { Pop-Location }
}
```
Avoid docker compose down -v, docker volume prune, FLUSHALL and offset resets for ordinary shutdown. Check configured volumes and Redis persistence before relying on restart durability.

## Git finalization
Extract documentation into a temporary folder, compare README/docs against existing files, merge or replace only as intended. From repository root:
```powershell
git status
git add README.md docs/
git diff --cached --stat
git diff --cached
git commit -m "docs: finalize StreamScale design and testing notes"
git branch --show-current
```
Push to the intended remote branch only after reviewing the staged changes. Do not commit credentials, tokens, raw personal data, node_modules or build output. This guide does not execute Git operations for you.
