# IoT Alert Engine

![Java](https://img.shields.io/badge/Java-17-orange?logo=java)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2-green?logo=springboot)
![AWS Lambda](https://img.shields.io/badge/AWS-Lambda-FF9900?logo=awslambda)
![DynamoDB](https://img.shields.io/badge/AWS-DynamoDB-4053D6?logo=amazondynamodb)
![Redis](https://img.shields.io/badge/Redis-7.2-DC382D?logo=redis)

This README is written as a **KT (knowledge transfer) document**: read it top to bottom and you
should be able to open any class, say what it does, and answer "what if" questions about it.
Every class and method name below exists in `src/main/java/com/mahindra/iot`.

---

## 1. What the project does

A device (or a simulator) sends one sensor reading, for example "TEMPERATURE = 55 on DEV-002".
The service:

1. decides if the reading is NORMAL, WARNING or CRITICAL (fixed thresholds per sensor type);
2. stores it in **DynamoDB**;
3. if it is WARNING/CRITICAL, sends an alert to **SNS** (email/SMS) and **SQS FIFO** (other systems),
   but only **once per cooldown window** per device + sensor + severity (Redis lock);
4. keeps the newest 50 readings and the latest alert per device in **Redis** for a live dashboard.

There are two entry points that use the same threshold rules: a Spring Boot REST API and a plain
AWS Lambda handler behind API Gateway.

| Area | Technology |
|---|---|
| Language / framework | Java 17, Spring Boot 3.2 (Web, Validation, Security, Cache, Data Redis) |
| Storage | AWS DynamoDB (AWS SDK v2 enhanced client) - no relational database |
| Cache / locks | Redis 7.2 (RedisTemplate + Spring Cache) |
| Messaging | AWS SNS (alerts to people), AWS SQS FIFO + DLQ (events/alerts to systems) |
| Serverless | AWS Lambda (`SensorIngestLambdaHandler`) |
| Security | Spring Security, stateless HTTP Basic |
| API docs | springdoc-openapi (Swagger UI at `/swagger-ui.html`) |
| Packaging / deploy | Docker, docker-compose, Kubernetes (Deployment + HPA), GitHub Actions |
| Tests | JUnit 5, Mockito, AssertJ, Spring MockMvc, Testcontainers (real Redis) |

---

## 2. Architecture

```mermaid
flowchart LR
    dev[IoT device / simulator]

    subgraph api[Spring Boot API - container]
        sec[SecurityConfig<br/>HTTP Basic]
        ctrl[SensorController]
        svc[SensorEventService]
        thr[ThresholdConfig]
        cool[AlertCooldownService]
        snsS[SnsAlertService]
        sqsS[SqsQueueService<br/>send + poll]
        repo[SensorEventRepository]
    end

    subgraph lambda[AWS Lambda]
        lh[SensorIngestLambdaHandler]
    end

    ddb[(DynamoDB<br/>iot-sensor-events)]
    redis[(Redis<br/>live list, latest alerts,<br/>cooldown keys, caches)]
    sns[[SNS topic iot-alerts]]
    sqs[[SQS FIFO iot-events.fifo<br/>+ DLQ after 3 receives]]

    dev -->|POST /api/v1/sensor/ingest| sec --> ctrl --> svc
    dev -->|API Gateway POST| lh
    svc --> thr
    svc --> repo --> ddb
    svc --> cool --> redis
    svc --> redis
    svc --> snsS --> sns
    svc --> sqsS --> sqs
    lh --> thr
    lh --> ddb
    lh --> sns
    lh --> sqs
```

**One paragraph per component**

- **SecurityConfig** - every request except health and Swagger must send a username/password
  (HTTP Basic). No sessions, no cookies, so no CSRF.
- **SensorController** - the only REST controller. It validates the JSON body (`@Valid`) and
  calls the service. It has no business logic.
- **SensorEventService** - the heart of the system: evaluate -> save -> alert -> enqueue. It also
  serves the read endpoints (dashboard, history, stats).
- **ThresholdConfig** - plain Java table of WARNING/CRITICAL limits per sensor type. Used by both
  the API and the Lambda so they can never disagree.
- **AlertCooldownService** - the "only one alert per 5 minutes" lock. Uses Redis `SET NX PX`
  (atomic), with an in-memory fallback if Redis is down.
- **SnsAlertService** - publishes an alert JSON to the SNS topic with filterable attributes.
- **SqsQueueService** - sends events and alerts to the SQS FIFO queue, and polls the same queue
  every 10 seconds (the consumer currently only logs; see section 8).
- **SensorEventRepository** - DynamoDB reads/writes for table `iot-sensor-events`.
- **SensorIngestLambdaHandler** - the serverless version of ingest (no Redis, no cooldown).

---

## 3. Project structure

```text
src/main/java/com/mahindra/iot
├── IoTAlertEngineApplication.java     Spring Boot main class (@EnableScheduling for the SQS poller)
├── config/
│   ├── AwsConfig.java                 Builds DynamoDbClient, DynamoDbEnhancedClient, SnsClient, SqsClient
│   ├── RedisConfig.java               RedisTemplate (JSON), cache TTLs, LoggingCacheErrorHandler
│   ├── SecurityConfig.java            Stateless HTTP Basic, public health/Swagger, one DEVICE user
│   └── ThresholdConfig.java           WARNING/CRITICAL limits, evaluate(), shared with the Lambda
├── controller/
│   ├── SensorController.java          All REST endpoints under /api/v1
│   └── ApiExceptionHandler.java       400 errors as RFC 7807 ProblemDetail JSON
├── lambda/
│   └── SensorIngestLambdaHandler.java API Gateway -> Lambda ingest (DynamoDB + SNS + SQS)
├── model/
│   ├── SensorIngestRequest.java       Request DTO with validation annotations
│   ├── SensorEvent.java               DynamoDB item (@DynamoDbBean): one stored reading
│   └── Alert.java                     Alert payload sent to SNS / SQS / Redis
├── repository/
│   └── SensorEventRepository.java     save(), findByDeviceId() (newest first, max 100)
└── service/
    ├── SensorEventService.java        Ingest pipeline + read endpoints
    ├── AlertCooldownService.java      tryAcquire() / release() - the alert de-duplication lock
    ├── SnsAlertService.java           publishAlert()
    └── SqsQueueService.java           enqueueEvent(), enqueueAlert(), pollQueue()

src/test/java/...                      Tests - see section 7
scripts/setup-aws.sh                   Creates the DynamoDB table + GSIs, SNS topic, SQS FIFO + DLQ
k8s/deployment.yaml                    Namespace, ConfigMap, Secret, Deployment (2 pods), HPA (2-6), Redis, Ingress
.github/workflows/ci.yml               mvn verify on every push / PR (no secrets needed)
.github/workflows/deploy.yml           Build image -> ECR -> deploy (runs on main/develop, needs AWS secrets)
```

---

## 4. Database and data stores

### 4.1 DynamoDB table `iot-sensor-events` (created by `scripts/setup-aws.sh`)

| Key / index | Attribute | Why it exists |
|---|---|---|
| Partition key | `deviceId` | All readings of one device live in one partition, so "history of DEV-1" is one Query, not a Scan. |
| Sort key | `timestamp` (ISO-8601 string) | ISO strings sort in time order, so `scanIndexForward(false)` returns newest first. |
| GSI `status-index` | `status` + `timestamp` | Lets you query "all CRITICAL readings" without a full scan (declared on `SensorEvent.getStatus()`; no endpoint uses it yet). |
| GSI `sensorType-index` | `sensorType` + `timestamp` | Same idea for "all CO2 readings" (no endpoint uses it yet). |

Other columns on `SensorEvent`: `value`, `unit`, `location`, `thresholdValue`, `alertId`,
`alertSuppressed`, `processedAt`. Billing mode is PAY_PER_REQUEST.

**Duplicates at the DB level.** DynamoDB has no unique constraints apart from the primary key.
The primary key is `deviceId + timestamp`. `PutItem` is an upsert: writing the same key twice
leaves one row (that is how `saveAlertIdOnEvent` updates the row). But the **timestamp is set by
the server** (`Instant.now()` in `SensorEventService.buildEvent`), so if a device retries the same
reading, the retry gets a new timestamp and becomes a second row. There is no client idempotency
key today (see section 8).

**Concurrency at the DB level.** Each ingest writes its own new row, so two requests never fight
over the same item. The only update is the second `save` of the same event in the same request.
No optimistic locking (version attribute) is needed for that reason.

### 4.2 Redis keys

| Key | Type | Written by | TTL | Purpose |
|---|---|---|---|---|
| `live:events` | List | `SensorEventService.pushLiveEvent` | none (trimmed to 50) | Newest 50 readings for the dashboard |
| `alerts:latest` | Hash deviceId -> Alert | `SensorEventService.cacheLatestAlert` | none | Latest alert per device |
| `alert:cooldown:{device}:{SENSOR}:{SEVERITY}` | String | `AlertCooldownService.tryAcquire` | cooldown window (300 s) | The alert lock |
| `live-dashboard::*`, `device-stats::{id}`, `alert-history::*` | Spring Cache | `@Cacheable` methods | 30 s / 1 min / 2 min | Read caches |

### 4.3 SQS FIFO queue `iot-events.fifo`

| Message | MessageGroupId | MessageDeduplicationId | Why |
|---|---|---|---|
| Every reading (`enqueueEvent`) | `deviceId` | `deviceId#timestamp` | Per-device order; an exact resend of the same message within 5 min is dropped by SQS |
| Alert (`enqueueAlert`) | `ALERTS` | `alertId` | One ordered stream of alerts |
| Alert from Lambda | `deviceId` | `alertId` | Per-device order |

Redrive policy: after **3** failed receives a message moves to `iot-events-dlq.fifo` (set in `scripts/setup-aws.sh`).

---

## 5. API walkthrough

Base URL `http://localhost:8080/api/v1`. "Auth" means HTTP Basic with the `APP_USERNAME` /
`APP_PASSWORD` user (role `DEVICE`). There is only one role, so the possible answers are
**401** (no or wrong credentials) or success - there is no 403 case.

### 5.1 POST /api/v1/sensor/ingest - ingest one reading

**Who:** authenticated user. **Request:**

```json
{ "deviceId": "DEV-002", "sensorType": "TEMPERATURE", "value": 55.0, "unit": "C", "location": "Server-Room" }
```

**Response 201:**

```json
{ "message": "Event ingested successfully", "deviceId": "DEV-002", "timestamp": "2026-01-01T10:00:00Z",
  "status": "CRITICAL", "alertFired": true, "alertSuppressed": false }
```

**Flow:** `SensorController.ingestEvent()` -> `SensorEventService.ingestEvent()` ->
`ThresholdConfig.evaluate()` -> `SensorEventRepository.save()` (DynamoDB) ->
`AlertCooldownService.tryAcquire()` (Redis) -> `SnsAlertService.publishAlert()` ->
`SqsQueueService.enqueueAlert()` / `enqueueEvent()`

1. Spring Security checks HTTP Basic. Missing/wrong -> **401**, the controller is never called.
2. `@Valid` checks the body: `deviceId` required, max 128 chars; `sensorType` required, max 64;
   `value` required. Failure -> **400** ProblemDetail from `ApiExceptionHandler.validation()`
   with an `errors` map per field. Broken JSON -> **400** from `ApiExceptionHandler.unreadable()`.
3. `ThresholdConfig.evaluate()` returns NORMAL / WARNING / CRITICAL (inclusive limits; unknown
   sensor types and NaN are NORMAL).
4. `buildEvent()` creates the `SensorEvent` with a server timestamp and the threshold that was crossed.
5. `repository.save(event)` - **required step**. If DynamoDB throws, the exception reaches the
   client as a 5xx and nothing else has happened, so a retry is safe.
6. `pushLiveEvent()` - LPUSH + LTRIM on `live:events` (best-effort).
7. If WARNING/CRITICAL: `alertIfNotInCooldown()` calls `tryAcquire()`.
   - Lock won -> `fireAlert()`: `buildAlert()` -> `publishToSns()` -> `enqueueAlertToSqs()` ->
     `saveAlertIdOnEvent()` (second PutItem, same key) -> `cacheLatestAlert()`.
   - Lock not won -> `alertSuppressed = true`, no alert.
8. `enqueueEventBestEffort()` sends every reading to SQS.
9. The controller returns 201 with `alertFired` (= an alertId was set) and `alertSuppressed`.

**Interview angles for this endpoint**

| Angle | Answer from the code |
|---|---|
| Duplicate alerts | `AlertCooldownService.tryAcquire()` does `SET alert:cooldown:... NX PX 300000`. Only the first breaching reading in 5 minutes gets `true`; the rest are stored with `alertSuppressed=true`. |
| Duplicate readings / idempotency | Not idempotent for client retries: the server timestamp makes each retry a new row. The design reduces retries instead: once the row is saved, later failures are logged and the response is still 201, so the device has no reason to resend. |
| Concurrency / race | Two pods receive the same breach at the same moment: `SET NX` is one atomic Redis command, so exactly one wins. Proven by `AlertCooldownRedisIntegrationTest.concurrentBreachesFireExactlyOneAlert` (16 threads, real Redis). The Redis-down fallback `tryAcquireLocally()` is `synchronized`, so it is safe inside one JVM but not across pods. |
| Escalation | Keys contain the severity, so WARNING then CRITICAL alerts twice (escalation matters). A WARNING first checks `hasKey(criticalKey)` so a CRITICAL followed by WARNING does not page again. |
| Transactions | There is no `@Transactional` - DynamoDB + Redis + SNS + SQS cannot be one transaction. The design uses ordering instead: "save first, then side effects, each side effect isolated in its own try/catch". |
| DynamoDB down | Step 5 throws -> 5xx -> client retries. Nothing was alerted for a reading that is not stored. |
| Redis down | Live list and latest-alert cache are skipped (logged); cooldown uses the in-memory map; `@CacheEvict` errors are logged by `RedisConfig.LoggingCacheErrorHandler`. Ingest still returns 201 - proven by `RedisDownIngestTest`. |
| SNS down | `publishToSns()` catches the error and calls `AlertCooldownService.release()`, so the next breaching reading retries the page instead of the device being silent for 5 minutes. The SQS alert is still sent. |
| SQS down | Logged; the reading (and alert) are already stored. |
| Caching | `@CacheEvict(allEntries = true)` on the three read caches, because a new reading changes all of them. |
| Security | 401 without credentials, no CSRF token needed (stateless, no cookies). `SensorControllerTest.ingestRequiresAuthentication`, `authenticatedIngestWorksWithoutCsrfToken`. |

### 5.2 GET /api/v1/dashboard/live - newest 50 readings

**Who:** authenticated. **Response 200:** JSON array of `SensorEvent` objects, newest first.

**Flow:** `SensorController.getLiveDashboard()` -> `SensorEventService.getLiveDashboard()`
(`@Cacheable("live-dashboard")`, 30 s TTL) -> Redis `LRANGE live:events 0 49`.

1. Spring Cache looks in `live-dashboard`. Hit -> returned without touching the list.
2. Miss -> reads the Redis list, stores the result in the cache for 30 s.

| Angle | Answer |
|---|---|
| Data freshness | Every ingest evicts this cache, so the data is at most one ingest old; under a steady ingest rate the cache rarely hits (trade-off noted in section 8). |
| Redis down | The cache read error is logged, then the method itself reads Redis and fails -> 500. This endpoint is a view over Redis, so it cannot work without Redis. |
| Concurrency | Read-only. LPUSH/LTRIM are single Redis commands, so the list never contains a half-written entry. |
| Security | 401 without credentials (`SensorControllerTest.readEndpointsRequireAuthentication`). |

### 5.3 GET /api/v1/alerts/history - latest alert per device

**Who:** authenticated. **Response 200:** `{ "DEV-002": { "alertId": "...", "severity": "CRITICAL", ... } }`

**Flow:** `SensorController.getAlertHistory()` -> `SensorEventService.getAlertHistory()`
(`@Cacheable("alert-history")`, 2 min TTL) -> Redis `HGETALL alerts:latest`.

| Angle | Answer |
|---|---|
| Duplicates | A hash keeps one value per device, so a new alert overwrites the old one - no growth. |
| Redis down | Same as 5.2: 500 (the data only lives in Redis). |
| Durability | Redis runs with `--appendonly yes` in docker-compose, but this is a cache view; the durable record is the `alertId` on the DynamoDB row. |

### 5.4 GET /api/v1/device/{deviceId}/history - stored readings of one device

**Who:** authenticated. **Response 200:** array of up to 100 `SensorEvent`, newest first.

**Flow:** `SensorController.getDeviceHistory()` -> `SensorEventService.getDeviceHistory()` ->
`SensorEventRepository.findByDeviceId()` -> DynamoDB Query on partition `deviceId`, `scanIndexForward(false)`.

1. Query one partition, sorted by timestamp descending, page size 100.
2. The loop stops after 100 items, because the SDK would otherwise keep fetching pages.

| Angle | Answer |
|---|---|
| Performance | Query on the partition key, never a Scan. Cost grows with the 100 items read, not with table size. |
| DynamoDB down | Exception -> 500. No cache on this endpoint. |
| Unknown device | Empty array (200), not 404. |
| Security | Any authenticated user can read any device (one shared device user, no per-device ownership - see section 8). |

### 5.5 GET /api/v1/device/{deviceId}/stats - counts and average

**Who:** authenticated. **Response 200:**

```json
{ "deviceId": "DEV-002", "totalEvents": 12, "warnings": 3, "criticals": 1, "averageValue": 41.5, "latestEvent": "2026-01-01T10:00:00Z" }
```

**Flow:** `SensorController.getDeviceStats()` -> `SensorEventService.getDeviceStats()`
(`@Cacheable("device-stats", key = deviceId)`, 1 min TTL) -> `SensorEventRepository.findByDeviceId()`.

1. Cache hit -> return. Miss -> read the newest 100 readings.
2. One `for` loop counts WARNING and CRITICAL and sums the values; average = sum / count.

| Angle | Answer |
|---|---|
| Caching | Cached per device for 1 minute; evicted on every ingest. If Redis is down, the cache error is logged and the stats come straight from DynamoDB. |
| Accuracy | Based on the last 100 readings only, and averages across all sensor types of that device. |

### 5.6 GET /api/v1/health - public health check

**Who:** anyone (permitted in `SecurityConfig`). **Response 200:** `{ "status": "UP", "service": "IoT Alert Engine", "version": "1.0.0" }`

Flow: `SensorController.health()` only - it does not check DynamoDB or Redis. Kubernetes liveness
and readiness probes call it (`k8s/deployment.yaml`).

### 5.7 Lambda: API Gateway POST -> `SensorIngestLambdaHandler.handleRequest()`

Same request body as 5.1. Steps: `parseBody()` -> `validate()` (400 on error, no AWS call) ->
`ThresholdConfig.evaluate()` -> `saveEvent()` (DynamoDB PutItem) -> if breached `publishAlert()`
(SNS publish + SQS send with group `deviceId`, dedup `alertId`) -> 201.

| Angle | Answer |
|---|---|
| Failure | Any AWS error -> 500 with `{"error":"Internal error"}`; the cause is only logged (`awsFailureIs500WithoutLeakingDetails`). |
| Cooldown | **None** - the Lambda has no Redis client, so every breach alerts. |
| Cold start | AWS clients are static fields in `DefaultClients`, created once per container and reused. |
| Same rules | It uses `new ThresholdConfig()`, the same class as the API (`lambdaAndApiShareThresholds`). |

### 5.8 Background job: `SqsQueueService.pollQueue()` every 10 s

1. Skips if the queue URL is not configured (contains `ACCOUNT_ID`).
2. Long-polls up to 10 messages (`waitTimeSeconds=5`, `visibilityTimeout=30`).
3. For each message: `processMessage()` (logs a preview), then `deleteMessage`.
4. On error the message is not deleted -> visible again after 30 s -> after 3 receives -> DLQ.

At-least-once delivery: a crash between processing and delete means the message is processed
again, so a real consumer must be idempotent (dedup on `alertId` or `deviceId#timestamp`).

---

## 6. Cross-cutting concerns

| Concern | How it works | Where |
|---|---|---|
| Security | `SecurityFilterChain`: CSRF off, STATELESS sessions, `/api/v1/health` + Swagger public, everything else authenticated, HTTP Basic. One in-memory user with role DEVICE; password encoded with the delegating encoder (bcrypt). The app refuses to start with a blank password. | `SecurityConfig` |
| Error handling | 400 for validation / bad JSON as ProblemDetail. Unhandled exceptions -> Spring's default 500. Lambda returns its own JSON errors. | `ApiExceptionHandler` |
| Caching | Redis-backed Spring Cache; TTL 30 s / 2 min / 1 min; evicted on ingest; cache errors logged, never thrown. | `RedisConfig`, `SensorEventService` |
| Rate limiting | Not implemented in the app. Alert flooding is limited by the cooldown, not request rate. | - |
| Logging / audit | SLF4J logs for every ingest, alert fired, alert suppressed and every swallowed failure. No separate audit table. | services |
| Config | `application.properties` with env-var overrides: `APP_USERNAME`, `APP_PASSWORD`, `ALERT_COOLDOWN_SECONDS`, `AWS_REGION`, `SNS_TOPIC_ARN`, `SQS_QUEUE_URL`, `REDIS_HOST`, `REDIS_PORT`. | `application.properties` |
| Thresholds | TEMPERATURE 35/50 °C, HUMIDITY 70/90 %, PRESSURE 1020/1040 hPa, CO2 1000/2000 ppm, MOTION 1/never. | `ThresholdConfig.THRESHOLDS` |

---

## 7. How to run and how to test

### Run

```bash
APP_USERNAME=device APP_PASSWORD=choose-a-password docker-compose up --build   # app + Redis
# Swagger UI: http://localhost:8080/swagger-ui.html
curl -u device:choose-a-password -X POST http://localhost:8080/api/v1/sensor/ingest \
  -H "Content-Type: application/json" \
  -d '{"deviceId":"DEV-002","sensorType":"TEMPERATURE","value":55.0,"location":"Server-Room"}'
```

Real DynamoDB/SNS/SQS need AWS credentials and the resources from `scripts/setup-aws.sh`.
Kubernetes: set the image and `APP_PASSWORD` in `k8s/deployment.yaml`, then `kubectl apply -f k8s/deployment.yaml`.

### Test

```bash
mvn -B verify      # 57 tests, no AWS account needed; Docker is used for the real-Redis test
```

| Test class | What it proves |
|---|---|
| `ThresholdConfigTest` | Inclusive limits for every sensor, MOTION never CRITICAL, unknown type / NaN = NORMAL, case-insensitive |
| `AlertCooldownServiceTest` | Claim, suppression, escalation / de-escalation, release, zero window, Redis-down fallback |
| `AlertCooldownRedisIntegrationTest` | Real Redis (Testcontainers): exactly 1 winner out of 16 concurrent claims, TTL expiry, release |
| `SensorEventServiceTest` | Save-first order, best-effort side effects, SNS failure releases cooldown, DynamoDB failure fails fast, stats |
| `RedisDownIngestTest` | Full Spring context with Redis unreachable: a CRITICAL ingest still returns 201 and alerts |
| `SensorControllerTest` | 401 without credentials, public health, no CSRF needed, ProblemDetail validation errors, malformed JSON |
| `SensorIngestLambdaHandlerTest` | 201/400/500, FIFO group + dedup ids, same thresholds as the API, no error detail leaked |
| `ApplicationContextSmokeTest` | The whole context starts with mocked AWS clients and no DataSource |
| `ProductionWiringTest` | The whole context starts with the real AWS clients from `AwsConfig` (dummy credentials, endpoints on a closed local port) and a real Redis; health is public, ingest needs credentials |

CI (`.github/workflows/ci.yml`) runs `mvn -B verify` on every push and pull request.

---

## 8. Not implemented / known limits (honest list)

- **No idempotency key on ingest.** A client retry of the same reading creates a second row
  (server-side timestamp). Fix idea: accept a client `eventId` and use a conditional put
  (`attribute_not_exists`).
- **Lambda path has no cooldown** (no Redis there), so it alerts on every breach.
- **Redis-down fallback is per pod.** With N pods and Redis down, up to N alerts per window.
- **Redis runs with `allkeys-lru`** in docker-compose: under memory pressure a cooldown key could
  be evicted early, allowing one extra alert.
- **Cache hit rate is low under steady ingest**, because every ingest clears all three read caches.
- **SQS consumer is a placeholder**: `processMessage()` only logs. The app polls the same queue it writes to.
- **One shared device user, one role.** No per-device identity, no ownership checks, so no 403 case.
- **No rate limiting** and the health endpoint does not check dependencies.
- GSIs `status-index` and `sensorType-index` exist but no endpoint queries them yet.
- `getDeviceStats` uses the last 100 readings, not a time window.

More short Q&A: [docs/INTERVIEW-NOTES.md](docs/INTERVIEW-NOTES.md).

## Author

**Chintala Mahindra**, Java Backend Developer, Hyderabad, India. License: MIT.
