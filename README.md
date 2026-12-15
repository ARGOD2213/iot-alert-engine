# IoT Alert Engine

![Java](https://img.shields.io/badge/Java-17-orange?logo=java)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2-green?logo=springboot)
![AWS Lambda](https://img.shields.io/badge/AWS-Lambda-FF9900?logo=awslambda)
![DynamoDB](https://img.shields.io/badge/AWS-DynamoDB-4053D6?logo=amazondynamodb)
![Redis](https://img.shields.io/badge/Redis-7.2-DC382D?logo=redis)

This service ingests sensor telemetry and raises threshold alerts. Each reading is checked against per-sensor
WARNING/CRITICAL thresholds, stored in DynamoDB and cached in Redis for a live dashboard.
Breaches are published to SNS (notifications) and to an SQS FIFO queue (downstream consumers).
A Redis-backed cooldown stops a device that stays above a threshold from flooding the alert topic.

Two entry points share the same threshold rules:

- a Spring Boot REST API (runs in Docker / Kubernetes);
- a plain AWS Lambda handler behind API Gateway.

---

## Architecture

```mermaid
flowchart LR
    dev[IoT device / simulator]

    subgraph api[Spring Boot API]
        ctrl[SensorController<br/>HTTP Basic, validation]
        svc[SensorEventService]
        thr[ThresholdConfig]
        cool[AlertCooldownService]
    end

    subgraph lambda[AWS Lambda]
        lh[SensorIngestLambdaHandler]
    end

    ddb[(DynamoDB<br/>iot-sensor-events)]
    redis[(Redis<br/>live list, latest alerts,<br/>cooldown keys, caches)]
    sns[[SNS topic<br/>iot-alerts]]
    sqs[[SQS FIFO queue<br/>+ DLQ]]

    dev -->|POST /api/v1/sensor/ingest| ctrl --> svc
    dev -->|API Gateway| lh
    svc --> thr
    lh --> thr
    svc --> ddb
    svc --> redis
    svc --> cool --> redis
    svc --> sns
    svc --> sqs
    lh --> ddb
    lh --> sns
    lh --> sqs
```

### Request flow (API path)

```mermaid
sequenceDiagram
    participant D as Device
    participant C as SensorController
    participant S as SensorEventService
    participant DB as DynamoDB
    participant R as Redis
    participant SN as SNS
    participant Q as SQS FIFO

    D->>C: POST /api/v1/sensor/ingest (Basic auth)
    C->>S: ingestEvent(request)
    S->>S: ThresholdConfig.evaluate -> NORMAL / WARNING / CRITICAL
    S->>DB: save(event)  (required: failure -> 5xx, client retries)
    S-->>R: push to live:events (best-effort)
    alt WARNING or CRITICAL
        S->>R: SET alert:cooldown:{device}:{sensor}:{severity} NX EX window
        alt claim won
            S-->>SN: publish alert (on failure: release claim)
            S-->>Q: enqueue alert (group ALERTS, dedup alertId)
            S-->>DB: save(event with alertId)
            S-->>R: alerts:latest[device] = alert
        else inside cooldown
            S->>S: alertSuppressed = true
        end
    end
    S-->>Q: enqueue event (group deviceId, dedup deviceId#timestamp)
    C-->>D: 201 {status, alertFired, alertSuppressed}
```

Dashed arrows are best-effort. If one of these steps fails, the error is logged and the request still succeeds,
because the reading is already stored.

---

## Design decisions

| Decision | Why |
|---|---|
| **Persist first, then side effects** | DynamoDB is the source of truth. If the write fails, the request fails and the device can retry. After the write, Redis, SNS and SQS failures are logged. They never turn a stored reading into a 5xx, which would make the device resend and create duplicates. |
| **Alert cooldown with `SET NX` + TTL** | `AlertCooldownService` claims `alert:cooldown:{device}:{SENSOR}:{SEVERITY}` atomically. Only the first breaching reading in the window fires; later ones are stored and flagged `alertSuppressed`. The window defaults to 300 s (`ALERT_COOLDOWN_SECONDS`). `AlertCooldownRedisIntegrationTest` proves the claim is atomic against a real Redis with 16 concurrent callers. |
| **Severity-aware cooldown** | Keys are per severity, so a WARNING-to-CRITICAL escalation always alerts. A WARNING is suppressed while a CRITICAL claim is active, so a de-escalation does not page twice. |
| **Release the claim if SNS fails** | Otherwise a failed publish would silence the device for the whole window. The next breaching reading retries the alert. |
| **In-memory fallback when Redis is down** | Cooldown falls back to a per-instance map. Alerts still fire, possibly once per instance, instead of being lost or flooding. |
| **One `ThresholdConfig` for API and Lambda** | Both paths call the same class, so they cannot disagree on what counts as a breach. Unknown sensor types and NaN values evaluate to NORMAL. |
| **MOTION is warning-only** | Motion is binary (1 = detected). It raises a WARNING and never a CRITICAL. |
| **SQS FIFO grouped by device** | Events use `MessageGroupId = deviceId`, so readings from one device are consumed in order while different devices proceed in parallel. Deduplication ids let SQS drop retried sends within its 5-minute window: `deviceId#timestamp` for events, `alertId` for alerts. |
| **Stateless HTTP Basic** | Devices send credentials with every request. There are no sessions and no CSRF tokens, because the client is not a browser. `/api/v1/health` and the API docs are public so container health checks work. The app refuses to start with a blank password. |
| **RFC 7807 errors** | Validation failures return `application/problem+json` with a per-field `errors` map. |

---

## Failure modes

| Failure | Behaviour |
|---|---|
| DynamoDB write fails | The request fails (5xx) and nothing is alerted or enqueued. The device retries. |
| Redis down | The live list and latest-alert cache are skipped and cooldown uses the in-memory fallback. Ingest still succeeds. |
| SNS publish fails | The error is logged and the cooldown claim is released, so the next reading retries. The SQS alert is still enqueued. |
| SQS send fails | The error is logged; the reading and alert stay stored. |
| SQS queue URL not configured | The poller skips polling instead of erroring every cycle. |
| Unknown sensor type / NaN value | The reading is stored as NORMAL and never alerts. |
| Invalid payload (missing fields, oversized ids) | The API returns a 400 ProblemDetail. The Lambda returns 400 with a JSON error. |
| Same device keeps breaching | One alert per device, sensor and severity per cooldown window. |

---

## Sensor thresholds

| Sensor type | WARNING | CRITICAL |
|---|---|---|
| TEMPERATURE | >= 35 °C | >= 50 °C |
| HUMIDITY | >= 70 % | >= 90 % |
| CO2 | >= 1000 ppm | >= 2000 ppm |
| PRESSURE | >= 1020 hPa | >= 1040 hPa |
| MOTION | >= 1 (detected) | never |

Sensor type matching is case-insensitive.

---

## Running locally

Prerequisites: Java 17, Maven, Docker.

```bash
# App + Redis
APP_USERNAME=device APP_PASSWORD=choose-a-password docker-compose up --build
```

The API listens on `http://localhost:8080`; Swagger UI is at `/swagger-ui.html`.

| Variable | Default | Purpose |
|---|---|---|
| `APP_USERNAME` / `APP_PASSWORD` | `device` / `change-me-locally` | HTTP Basic credentials for the API. Set a real password outside local use. |
| `ALERT_COOLDOWN_SECONDS` | `300` | Cooldown window; `0` disables it. |
| `AWS_REGION`, `SNS_TOPIC_ARN`, `SQS_QUEUE_URL` | see `application.properties` | AWS resources. `scripts/setup-aws.sh` provisions them. |
| `REDIS_HOST`, `REDIS_PORT` | `localhost`, `6379` | Redis connection. |

All events are stored in DynamoDB; there is no relational database.

### Example requests

```bash
# WARNING (38 °C)
curl -u device:change-me-locally -X POST http://localhost:8080/api/v1/sensor/ingest \
  -H "Content-Type: application/json" \
  -d '{"deviceId":"DEV-001","sensorType":"TEMPERATURE","value":38.0,"location":"Lab-1"}'

# CRITICAL (55 °C)
curl -u device:change-me-locally -X POST http://localhost:8080/api/v1/sensor/ingest \
  -H "Content-Type: application/json" \
  -d '{"deviceId":"DEV-002","sensorType":"TEMPERATURE","value":55.0,"location":"Server-Room"}'
```

Response:

```json
{
  "message": "Event ingested successfully",
  "deviceId": "DEV-002",
  "timestamp": "2026-01-01T10:00:00Z",
  "status": "CRITICAL",
  "alertFired": true,
  "alertSuppressed": false
}
```

If you send the same CRITICAL reading again within the cooldown window, the response has
`"alertFired": false, "alertSuppressed": true`.

### Endpoints

| Method | Path | Notes |
|---|---|---|
| POST | `/api/v1/sensor/ingest` | Ingest one reading |
| GET | `/api/v1/dashboard/live` | Last 50 readings (Redis list, cached 30 s) |
| GET | `/api/v1/alerts/history` | Latest alert per device (cached 2 min) |
| GET | `/api/v1/device/{id}/history` | Up to 100 readings from DynamoDB |
| GET | `/api/v1/device/{id}/stats` | Counts and average (cached 1 min) |
| GET | `/api/v1/health` | Public health check |

---

## Testing

```bash
mvn -B verify
```

This runs 56 tests and needs no AWS account or secrets. Unit tests mock the AWS clients and Redis.
`AlertCooldownRedisIntegrationTest` starts a real Redis with Testcontainers when Docker is
available and is skipped otherwise.

| Test class | Covers |
|---|---|
| `ThresholdConfigTest` | Boundaries for every sensor, MOTION warning-only, unknown types, NaN, case handling |
| `AlertCooldownServiceTest` | Claim, suppression, escalation and de-escalation, release, zero window, Redis-down fallback |
| `AlertCooldownRedisIntegrationTest` | Exactly one winner among 16 concurrent claims, TTL expiry, release |
| `SensorEventServiceTest` | Persist-first ordering, best-effort side effects, SNS failure releases cooldown, suppression |
| `SensorIngestLambdaHandlerTest` | Status codes, FIFO group and dedup ids, shared thresholds, no detail leaked on 500 |
| `ApplicationContextSmokeTest` | Full context boots with mocked AWS clients and no DataSource |
| `SensorControllerTest` | Auth (401 without credentials, public health, no CSRF), validation errors as ProblemDetail |

CI (`.github/workflows/ci.yml`) runs `mvn verify` on every push and pull request.
`deploy.yml` builds and deploys from `main` / `develop` and needs AWS secrets.

---

## Known limitations

See also [docs/INTERVIEW-NOTES.md](docs/INTERVIEW-NOTES.md).

- The Lambda path has no Redis, so it does not apply the alert cooldown.
- The in-memory cooldown fallback is per instance. With N pods and Redis down, up to N alerts can fire per window.
- SQS deduplication only covers 5 minutes, so consumers should still be idempotent.

---

## Kubernetes

```bash
# Set the image in k8s/deployment.yaml and APP_PASSWORD in the Secret, then:
kubectl apply -f k8s/deployment.yaml
kubectl get pods -n iot-engine
```

Liveness and readiness probes call `/api/v1/health`. A HorizontalPodAutoscaler scales the deployment from 2 to 6 pods based on CPU.

---

## Tech stack

- Language and framework: Java 17, Spring Boot 3.2, Spring Security (HTTP Basic)
- AWS: SDK v2 (DynamoDB enhanced client, SNS, SQS), Lambda
- Infrastructure: Redis 7.2, Docker, Kubernetes, GitHub Actions
- Testing: JUnit 5, Mockito, AssertJ, Testcontainers

---

## Author

**Chintala Mahindra**, Java Backend Developer, Hyderabad, India

## License

MIT
