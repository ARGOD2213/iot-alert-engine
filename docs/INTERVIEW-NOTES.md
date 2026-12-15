# Interview notes: IoT Alert Engine

Short answers in plain words. Each one matches the code and the README (section numbers in brackets).

## Explain the project in 30 seconds

A device POSTs a reading. `ThresholdConfig` says NORMAL, WARNING or CRITICAL. The reading is
saved in DynamoDB first. Only after that we try the side effects: Redis live list, SNS alert,
SQS FIFO messages. A Redis `SET NX` key per device + sensor + severity makes sure a device that
stays hot sends one alert per 5 minutes, not one per reading. A Lambda handler offers the same
ingest without Spring and uses the same `ThresholdConfig`. (README 1, 2)

## Flow and design

**Walk me through POST /sensor/ingest.**
Security (HTTP Basic) -> `@Valid` -> `SensorEventService.ingestEvent()`: evaluate -> `buildEvent()`
-> `repository.save()` -> `pushLiveEvent()` -> `alertIfNotInCooldown()` -> `fireAlert()` ->
`enqueueEventBestEffort()` -> 201. (README 5.1)

**Why save to DynamoDB before alerting?**
The stored row is the truth. If the save fails, the client gets a 5xx and retries, and we never
alerted for a reading we do not have.

**Why are SNS/SQS/Redis errors swallowed after the save?**
A 5xx after the row is stored makes the device resend it -> duplicate rows. So we log the error
and still return 201, with `alertFired` / `alertSuppressed` telling the truth.

**Where is @Transactional?**
Nowhere. DynamoDB, Redis, SNS and SQS cannot share one transaction. We use ordering (save first)
and isolate each side effect in its own try/catch instead.

## Duplicates and idempotency

**How do you stop duplicate alerts?**
`AlertCooldownService.tryAcquire()` -> Redis `SET key value NX PX window`. First caller wins,
everyone else is suppressed until the key expires.

**Is ingest idempotent?**
No. The timestamp is generated on the server, so a retried request is a new row. Fix: a client
`eventId` + DynamoDB conditional put (`attribute_not_exists`). (README 8)

**What does the SQS deduplication id do?**
SQS FIFO drops a message with the same dedup id sent within 5 minutes. Events use
`deviceId#timestamp`, alerts use `alertId`. It protects against the producer resending the same
message, not against the client resending the HTTP request.

## Concurrency

**Two pods get the same breach at the same millisecond. How many alerts?**
One. `SET NX` is a single atomic Redis command. `AlertCooldownRedisIntegrationTest` runs 16
threads against a real Redis and asserts exactly one winner.

**And if Redis is down?**
`tryAcquireLocally()` uses an in-memory map and is `synchronized`, so it is safe inside one JVM.
Across N pods you can get up to N alerts per window. We accept that: some duplicates are better
than no alerts.

**Do you need optimistic locking in DynamoDB?**
No. Every ingest writes a new item (new timestamp). The only overwrite is our own second save of
the same event in the same request.

## Failures

| What is down | What happens |
|---|---|
| DynamoDB | 5xx, nothing alerted, client retries |
| Redis | Ingest still 201 (`RedisDownIngestTest`); cooldown in memory; dashboard/alert-history endpoints fail; stats read DynamoDB directly |
| SNS | Logged, cooldown released so the next reading retries the page |
| SQS | Logged; reading already stored |
| SQS consumer fails | Message not deleted -> back after 30 s visibility timeout -> DLQ after 3 receives |

**Why did you add `LoggingCacheErrorHandler`?**
Spring's default cache error handler rethrows. With Redis down, the `@CacheEvict` on ingest threw
after the reading was saved, giving a 500 and a device retry. Now cache errors are logged only.

## Messaging

**Why FIFO grouped by deviceId?**
Per-device order is what consumers need (state changes per device). One global group would make
the whole queue single-threaded. Different devices still flow in parallel.

**Why are alerts in group `ALERTS` in the API but `deviceId` in the Lambda?**
Honest answer: two choices for the same thing. `ALERTS` gives one ordered alert stream but no
parallelism; `deviceId` scales better. I would align them on `deviceId`.

## Security

**Why HTTP Basic, not JWT?**
Clients are devices, not browsers. No login flow, no user database. Basic over TLS with one
secret per deployment is the simplest working option. Stateless, so CSRF is off.

**401 vs 403?**
Only 401 exists: one user, one role (DEVICE), so an authenticated caller can call everything.

## Caching

**What is cached?** Dashboard (30 s), alert history (2 min), device stats (1 min), all in Redis
via `@Cacheable`. Every ingest clears all of them with `@CacheEvict(allEntries = true)`.
Trade-off: always fresh, but under constant ingest the hit rate is low.

## Honest gaps

- No idempotency key on ingest; Lambda has no cooldown.
- Single shared device user, no per-device ownership, no rate limiting.
- SQS consumer only logs; health endpoint does not check dependencies.
- Redis `allkeys-lru` could evict a cooldown key under memory pressure.
- Stats use the last 100 readings and mix sensor types.
