# Interview notes: IoT Alert Engine

Short answers to the questions this project usually raises. Everything here matches the code
in `src/main/java/com/mahindra/iot`.

## One-paragraph summary

A device POSTs a reading. `ThresholdConfig` classifies it as NORMAL, WARNING or CRITICAL.
The reading is written to DynamoDB first; only then are side effects attempted: Redis live
list, SNS alert, SQS FIFO messages. A Redis `SET NX` cooldown key per device, sensor and
severity makes sure a device that stays hot produces one alert per window instead of one per
reading. The same `ThresholdConfig` class is used by the Lambda entry point.

## Likely questions

**Why write to DynamoDB before alerting?**
The stored reading is the record of truth. If the write fails, the client gets a 5xx and
retries, and nothing has been alerted for a reading we do not have. If we alerted first and
the write failed, a retry would alert twice.

**Why are SNS/SQS/Redis failures swallowed after the write?**
Returning a 5xx after the reading is stored makes the device resend it, which creates
duplicates. So those failures are logged, and the response still says what happened
(`alertFired`, `alertSuppressed`).

**How does the cooldown avoid races between pods?**
`SET key value NX EX window` is a single atomic Redis command, so exactly one caller wins the
claim. `AlertCooldownRedisIntegrationTest` fires 16 concurrent claims against a real Redis and
asserts exactly one wins.

**What if SNS fails after the claim was taken?**
The claim is deleted, so the next breaching reading tries again instead of the device going
silent for five minutes.

**What if Redis is down?**
Cooldown falls back to an in-memory map per instance. Trade-off: with N pods you can get up
to N alerts per window, which is better than losing alerts or alerting on every reading.

**Escalation?**
Keys include severity. WARNING then CRITICAL alerts twice (an escalation matters). CRITICAL
then WARNING inside the window does not alert again, because a WARNING checks for an active
CRITICAL key first.

**Why FIFO grouped by deviceId?**
Per-device ordering is what a consumer needs (state transitions per device); global ordering
would serialise everything. Dedup ids (`deviceId#timestamp`, `alertId`) let SQS drop retried
sends within 5 minutes. Consumers still need to be idempotent beyond that window.

**Why HTTP Basic instead of JWT?**
The clients are devices, not browsers, there is no login flow and no user store. Basic over
TLS with a per-deployment secret is the simplest thing that works; it is stateless and CSRF is
disabled because there are no cookies.

## Honest gaps

- The Lambda path has no cooldown (no Redis client there).
- The cooldown is per device, sensor and severity, not per location or per alert recipient.
- The device credentials are a single shared user; per-device identity would need mTLS or
  signed tokens.
- `getDeviceStats` reads up to 100 recent readings from DynamoDB; it is not a time-windowed
  aggregate, and `averageValue` mixes sensor types if one device reports several.
