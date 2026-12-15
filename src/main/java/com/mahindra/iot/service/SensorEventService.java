package com.mahindra.iot.service;

import com.mahindra.iot.config.ThresholdConfig;
import com.mahindra.iot.model.Alert;
import com.mahindra.iot.model.SensorEvent;
import com.mahindra.iot.model.SensorIngestRequest;
import com.mahindra.iot.repository.SensorEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Ingest pipeline: evaluate thresholds -> persist -> (if breached and not in cooldown) alert.
 *
 * <p>Failure policy: persistence is required (a DynamoDB failure fails the request so the client
 * retries). Everything after persistence is best-effort and never fails an ingest that was
 * already stored: Redis caches, SNS and SQS errors are logged. If SNS fails the cooldown claim is
 * released so the next breaching reading retries the alert.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class SensorEventService {

    private final SensorEventRepository repository;
    private final ThresholdConfig thresholdConfig;
    private final SnsAlertService snsAlertService;
    private final SqsQueueService sqsQueueService;
    private final RedisTemplate<String, Object> redisTemplate;
    private final AlertCooldownService alertCooldownService;

    /** Redis list holding the newest readings (newest first) for the live dashboard. */
    private static final String LIVE_EVENTS_KEY = "live:events";
    /** Redis hash: deviceId -> latest alert for that device. */
    private static final String LATEST_ALERTS_KEY = "alerts:latest";
    private static final int LIVE_EVENTS_MAX = 50;

    // ── INGEST ──────────────────────────────────────────────────────────────

    /**
     * Stores one reading and, if it breaches a threshold, fires an alert.
     *
     * <p>The read caches are cleared because a new reading changes the dashboard, the device
     * stats and possibly the alert history.
     */
    @CacheEvict(value = {"live-dashboard", "device-stats", "alert-history"}, allEntries = true)
    public SensorEvent ingestEvent(SensorIngestRequest request) {
        String status = thresholdConfig.evaluate(request.getSensorType(), request.getValue());
        SensorEvent event = buildEvent(request, status);

        // Step 1 - persist first. If DynamoDB fails, the exception goes back to the client
        // (HTTP 500) and the client can safely retry; nothing else has happened yet.
        repository.save(event);

        // Step 2 - best-effort live dashboard cache.
        pushLiveEvent(event);

        // Step 3 - alert only for WARNING / CRITICAL, and only once per cooldown window.
        if (isAlertSeverity(status)) {
            alertIfNotInCooldown(event, status);
        }

        // Step 4 - every reading also goes to SQS for downstream consumers (best-effort).
        enqueueEventBestEffort(event);

        log.info("Ingested event: device={}, type={}, value={}, status={}",
                request.getDeviceId(), request.getSensorType(), request.getValue(), status);
        return event;
    }

    private SensorEvent buildEvent(SensorIngestRequest request, String status) {
        String timestamp = Instant.now().toString();

        String unit = request.getUnit();
        if (unit == null) {
            unit = "";
        }
        String location = request.getLocation();
        if (location == null) {
            location = "unknown";
        }
        double crossedThreshold = thresholdConfig.getThresholdForStatus(request.getSensorType(), status);

        return SensorEvent.builder()
                .deviceId(request.getDeviceId())
                .timestamp(timestamp)
                .sensorType(request.getSensorType().toUpperCase())
                .value(request.getValue())
                .unit(unit)
                .location(location)
                .status(status)
                .thresholdValue(crossedThreshold)
                .processedAt(timestamp)
                .build();
    }

    private static boolean isAlertSeverity(String status) {
        return ThresholdConfig.WARNING.equals(status) || ThresholdConfig.CRITICAL.equals(status);
    }

    private void alertIfNotInCooldown(SensorEvent event, String status) {
        // The cooldown claim is an atomic Redis SET NX, so two concurrent requests for the same
        // device + sensor + severity cannot both get "true" - only one alert is sent.
        boolean claimed = alertCooldownService.tryAcquire(event.getDeviceId(), event.getSensorType(), status);
        if (claimed) {
            fireAlert(event);
        } else {
            event.setAlertSuppressed(true);
            log.info("Alert suppressed (cooldown): device={}, type={}, severity={}",
                    event.getDeviceId(), event.getSensorType(), status);
        }
    }

    private void enqueueEventBestEffort(SensorEvent event) {
        try {
            sqsQueueService.enqueueEvent(event);
        } catch (RuntimeException e) {
            log.error("Event stored but not enqueued to SQS: device={}, error={}", event.getDeviceId(), e.getMessage());
        }
    }

    // ── ALERT ───────────────────────────────────────────────────────────────

    private void fireAlert(SensorEvent event) {
        Alert alert = buildAlert(event);

        publishToSns(alert, event);
        enqueueAlertToSqs(alert);
        saveAlertIdOnEvent(event, alert.getAlertId());
        cacheLatestAlert(event.getDeviceId(), alert);

        log.warn("ALERT FIRED: alertId={}, device={}, severity={}",
                alert.getAlertId(), event.getDeviceId(), event.getStatus());
    }

    private Alert buildAlert(SensorEvent event) {
        String message = String.format("[%s] Device %s: %s reading %.2f %s exceeds threshold %.2f",
                event.getStatus(), event.getDeviceId(), event.getSensorType(),
                event.getValue(), event.getUnit(), event.getThresholdValue());

        return Alert.builder()
                .alertId(UUID.randomUUID().toString())
                .deviceId(event.getDeviceId())
                .sensorType(event.getSensorType())
                .value(event.getValue())
                .threshold(event.getThresholdValue())
                .severity(event.getStatus())
                .message(message)
                .timestamp(event.getTimestamp())
                .build();
    }

    private void publishToSns(Alert alert, SensorEvent event) {
        try {
            String snsMessageId = snsAlertService.publishAlert(alert);
            alert.setSnsMessageId(snsMessageId);
        } catch (RuntimeException e) {
            // Release the cooldown so the next breaching reading tries again,
            // instead of staying silent for the whole window after a failed page.
            alertCooldownService.release(event.getDeviceId(), event.getSensorType(), event.getStatus());
            log.error("Alert {} not published to SNS, cooldown released: {}", alert.getAlertId(), e.getMessage());
        }
    }

    private void enqueueAlertToSqs(Alert alert) {
        try {
            String sqsMessageId = sqsQueueService.enqueueAlert(alert);
            alert.setSqsMessageId(sqsMessageId);
        } catch (RuntimeException e) {
            log.error("Alert {} not enqueued to SQS: {}", alert.getAlertId(), e.getMessage());
        }
    }

    private void saveAlertIdOnEvent(SensorEvent event, String alertId) {
        event.setAlertId(alertId);
        try {
            // Same deviceId + timestamp key, so this overwrites the row saved in step 1.
            repository.save(event);
        } catch (RuntimeException e) {
            log.error("Alert {} fired but alertId not persisted on event: {}", alertId, e.getMessage());
        }
    }

    private void cacheLatestAlert(String deviceId, Alert alert) {
        try {
            redisTemplate.opsForHash().put(LATEST_ALERTS_KEY, deviceId, alert);
        } catch (RuntimeException e) {
            log.warn("Redis unavailable, latest-alert cache not updated: {}", e.getMessage());
        }
    }

    private void pushLiveEvent(SensorEvent event) {
        try {
            // LPUSH then LTRIM keeps only the newest LIVE_EVENTS_MAX readings.
            redisTemplate.opsForList().leftPush(LIVE_EVENTS_KEY, event);
            redisTemplate.opsForList().trim(LIVE_EVENTS_KEY, 0, LIVE_EVENTS_MAX - 1);
        } catch (RuntimeException e) {
            log.warn("Redis unavailable, live event not cached: {}", e.getMessage());
        }
    }

    // ── READS ───────────────────────────────────────────────────────────────

    @Cacheable(value = "live-dashboard")
    public List<Object> getLiveDashboard() {
        List<Object> events = redisTemplate.opsForList().range(LIVE_EVENTS_KEY, 0, LIVE_EVENTS_MAX - 1);
        if (events == null) {
            return Collections.emptyList();
        }
        return events;
    }

    @Cacheable(value = "device-stats", key = "#deviceId")
    public Map<String, Object> getDeviceStats(String deviceId) {
        List<SensorEvent> events = repository.findByDeviceId(deviceId);

        long warnings = 0;
        long criticals = 0;
        double sum = 0;
        for (SensorEvent event : events) {
            if (ThresholdConfig.WARNING.equals(event.getStatus())) {
                warnings++;
            }
            if (ThresholdConfig.CRITICAL.equals(event.getStatus())) {
                criticals++;
            }
            sum += event.getValue();
        }

        double averageValue = 0.0;
        String latestEvent = "N/A";
        if (!events.isEmpty()) {
            averageValue = sum / events.size();
            // The repository returns newest first, so index 0 is the latest reading.
            latestEvent = events.get(0).getTimestamp();
        }

        return Map.of(
            "deviceId", deviceId,
            "totalEvents", events.size(),
            "warnings", warnings,
            "criticals", criticals,
            "averageValue", averageValue,
            "latestEvent", latestEvent
        );
    }

    @Cacheable(value = "alert-history")
    public Map<Object, Object> getAlertHistory() {
        return redisTemplate.opsForHash().entries(LATEST_ALERTS_KEY);
    }

    public List<SensorEvent> getDeviceHistory(String deviceId) {
        return repository.findByDeviceId(deviceId);
    }
}
