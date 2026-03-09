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

@Service
@RequiredArgsConstructor
@Slf4j
public class SensorEventService {

    private final SensorEventRepository repository;
    private final ThresholdConfig thresholdConfig;
    private final SnsAlertService snsAlertService;
    private final SqsQueueService sqsQueueService;
    private final RedisTemplate<String, Object> redisTemplate;

    private static final String LIVE_EVENTS_KEY = "live:events";
    private static final int LIVE_EVENTS_MAX = 50;

    @CacheEvict(value = {"live-dashboard", "device-stats"}, allEntries = true)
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
                .thresholdValue(thresholdConfig.getWarningThreshold(request.getSensorType()))
                .processedAt(timestamp)
                .build();

        // Save to DynamoDB
        repository.save(event);

        // Push to Redis live stream (capped list for real-time dashboard)
        redisTemplate.opsForList().leftPush(LIVE_EVENTS_KEY, event);
        redisTemplate.opsForList().trim(LIVE_EVENTS_KEY, 0, LIVE_EVENTS_MAX - 1);

        // If threshold breached — fire alert pipeline
        if ("WARNING".equals(status) || "CRITICAL".equals(status)) {
            fireAlert(event);
        }

        // Always enqueue to SQS for async downstream processing
        sqsQueueService.enqueueEvent(event);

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

        // Publish to SNS (email/SMS notification)
        String snsMessageId = snsAlertService.publishAlert(alert);
        alert.setSnsMessageId(snsMessageId);

        // Enqueue to SQS (downstream consumers)
        String sqsMessageId = sqsQueueService.enqueueAlert(alert);
        alert.setSqsMessageId(sqsMessageId);

        // Update event with alertId
        event.setAlertId(alertId);
        repository.save(event);

        // Cache latest alert per device in Redis
        redisTemplate.opsForHash().put("alerts:latest", event.getDeviceId(), alert);

        log.warn("ALERT FIRED: alertId={}, device={}, severity={}", alertId, event.getDeviceId(), event.getStatus());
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
        return redisTemplate.opsForHash().entries("alerts:latest");
    }

    public List<SensorEvent> getDeviceHistory(String deviceId) {
        return repository.findByDeviceId(deviceId);
    }
}
