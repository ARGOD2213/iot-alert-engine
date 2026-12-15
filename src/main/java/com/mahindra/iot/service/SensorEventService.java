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
import java.util.*;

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

    private static final String LIVE_EVENTS_KEY = "live:events";
    private static final String LATEST_ALERTS_KEY = "alerts:latest";
    private static final int LIVE_EVENTS_MAX = 50;

    @CacheEvict(value = {"live-dashboard", "device-stats", "alert-history"}, allEntries = true)
    public SensorEvent ingestEvent(SensorIngestRequest request) {
        String timestamp = Instant.now().toString();
        String status = thresholdConfig.evaluate(request.getSensorType(), request.getValue());

        SensorEvent event = SensorEvent.builder()
                .deviceId(request.getDeviceId())
                .timestamp(timestamp)
                .sensorType(request.getSensorType().toUpperCase())
                .value(request.getValue())
                .unit(request.getUnit() != null ? request.getUnit() : "")
                .location(request.getLocation() != null ? request.getLocation() : "unknown")
                .status(status)
                .thresholdValue("CRITICAL".equals(status)
                        ? thresholdConfig.getCriticalThreshold(request.getSensorType())
                        : thresholdConfig.getWarningThreshold(request.getSensorType()))
                .processedAt(timestamp)
                .build();

        // Persist first: if this fails the request fails and the client can retry.
        repository.save(event);

        pushLiveEvent(event);

        if ("WARNING".equals(status) || "CRITICAL".equals(status)) {
            if (alertCooldownService.tryAcquire(event.getDeviceId(), event.getSensorType(), status)) {
                fireAlert(event);
            } else {
                event.setAlertSuppressed(true);
                log.info("Alert suppressed (cooldown): device={}, type={}, severity={}",
                        event.getDeviceId(), event.getSensorType(), status);
            }
        }

        // Every reading also goes to SQS for downstream consumers (best-effort).
        try {
            sqsQueueService.enqueueEvent(event);
        } catch (RuntimeException e) {
            log.error("Event stored but not enqueued to SQS: device={}, error={}", event.getDeviceId(), e.getMessage());
        }

        log.info("Ingested event: device={}, type={}, value={}, status={}",
                request.getDeviceId(), request.getSensorType(), request.getValue(), status);
        return event;
    }

    private void fireAlert(SensorEvent event) {
        String alertId = UUID.randomUUID().toString();
        Alert alert = Alert.builder()
                .alertId(alertId)
                .deviceId(event.getDeviceId())
                .sensorType(event.getSensorType())
                .value(event.getValue())
                .threshold(event.getThresholdValue())
                .severity(event.getStatus())
                .message(String.format("[%s] Device %s: %s reading %.2f %s exceeds threshold %.2f",
                        event.getStatus(), event.getDeviceId(), event.getSensorType(),
                        event.getValue(), event.getUnit(), event.getThresholdValue()))
                .timestamp(event.getTimestamp())
                .build();

        try {
            alert.setSnsMessageId(snsAlertService.publishAlert(alert));
        } catch (RuntimeException e) {
            // Let the next breaching reading try again instead of staying silent for the window.
            alertCooldownService.release(event.getDeviceId(), event.getSensorType(), event.getStatus());
            log.error("Alert {} not published to SNS, cooldown released: {}", alertId, e.getMessage());
        }

        try {
            alert.setSqsMessageId(sqsQueueService.enqueueAlert(alert));
        } catch (RuntimeException e) {
            log.error("Alert {} not enqueued to SQS: {}", alertId, e.getMessage());
        }

        event.setAlertId(alertId);
        try {
            repository.save(event);
        } catch (RuntimeException e) {
            log.error("Alert {} fired but alertId not persisted on event: {}", alertId, e.getMessage());
        }

        try {
            redisTemplate.opsForHash().put(LATEST_ALERTS_KEY, event.getDeviceId(), alert);
        } catch (RuntimeException e) {
            log.warn("Redis unavailable, latest-alert cache not updated: {}", e.getMessage());
        }

        log.warn("ALERT FIRED: alertId={}, device={}, severity={}", alertId, event.getDeviceId(), event.getStatus());
    }

    private void pushLiveEvent(SensorEvent event) {
        try {
            redisTemplate.opsForList().leftPush(LIVE_EVENTS_KEY, event);
            redisTemplate.opsForList().trim(LIVE_EVENTS_KEY, 0, LIVE_EVENTS_MAX - 1);
        } catch (RuntimeException e) {
            log.warn("Redis unavailable, live event not cached: {}", e.getMessage());
        }
    }

    @Cacheable(value = "live-dashboard")
    public List<Object> getLiveDashboard() {
        List<Object> events = redisTemplate.opsForList().range(LIVE_EVENTS_KEY, 0, LIVE_EVENTS_MAX - 1);
        return events != null ? events : Collections.emptyList();
    }

    @Cacheable(value = "device-stats", key = "#deviceId")
    public Map<String, Object> getDeviceStats(String deviceId) {
        List<SensorEvent> events = repository.findByDeviceId(deviceId);
        long warnings = events.stream().filter(e -> "WARNING".equals(e.getStatus())).count();
        long criticals = events.stream().filter(e -> "CRITICAL".equals(e.getStatus())).count();
        OptionalDouble avg = events.stream().mapToDouble(SensorEvent::getValue).average();

        return Map.of(
            "deviceId", deviceId,
            "totalEvents", events.size(),
            "warnings", warnings,
            "criticals", criticals,
            "averageValue", avg.orElse(0.0),
            "latestEvent", events.isEmpty() ? "N/A" : events.get(0).getTimestamp()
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
