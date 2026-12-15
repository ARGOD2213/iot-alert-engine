package com.mahindra.iot.controller;

import com.mahindra.iot.model.SensorEvent;
import com.mahindra.iot.model.SensorIngestRequest;
import com.mahindra.iot.service.SensorEventService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
@Tag(name = "IoT Alert Engine", description = "Sensor ingestion, alerting, and dashboard APIs")
public class SensorController {

    private final SensorEventService sensorEventService;

    // ── INGEST ──────────────────────────────────────────────────────────────

    @PostMapping("/sensor/ingest")
    @Operation(summary = "Ingest sensor telemetry",
               description = "Accepts sensor payload, evaluates thresholds, fires SNS/SQS alerts if breached, persists to DynamoDB")
    public ResponseEntity<Map<String, Object>> ingestEvent(@Valid @RequestBody SensorIngestRequest request) {
        SensorEvent event = sensorEventService.ingestEvent(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
            "message", "Event ingested successfully",
            "deviceId", event.getDeviceId(),
            "timestamp", event.getTimestamp(),
            "status", event.getStatus(),
            "alertFired", event.getAlertId() != null,
            "alertSuppressed", Boolean.TRUE.equals(event.getAlertSuppressed())
        ));
    }

    // ── DASHBOARD ───────────────────────────────────────────────────────────

    @GetMapping("/dashboard/live")
    @Operation(summary = "Live event stream",
               description = "Returns last 50 sensor events from Redis cache — refreshed every 30 seconds")
    public ResponseEntity<List<Object>> getLiveDashboard() {
        return ResponseEntity.ok(sensorEventService.getLiveDashboard());
    }

    @GetMapping("/alerts/history")
    @Operation(summary = "Latest alert per device",
               description = "Returns most recent alert for each device from Redis cache")
    public ResponseEntity<Map<Object, Object>> getAlertHistory() {
        return ResponseEntity.ok(sensorEventService.getAlertHistory());
    }

    // ── DEVICE ──────────────────────────────────────────────────────────────

    @GetMapping("/device/{deviceId}/history")
    @Operation(summary = "Device event history from DynamoDB",
               description = "Returns full event history for a device, sorted by latest first")
    public ResponseEntity<List<SensorEvent>> getDeviceHistory(@PathVariable String deviceId) {
        return ResponseEntity.ok(sensorEventService.getDeviceHistory(deviceId));
    }

    @GetMapping("/device/{deviceId}/stats")
    @Operation(summary = "Device statistics",
               description = "Returns warning/critical counts, average value, total events. Cached in Redis for 1 min.")
    public ResponseEntity<Map<String, Object>> getDeviceStats(@PathVariable String deviceId) {
        return ResponseEntity.ok(sensorEventService.getDeviceStats(deviceId));
    }

    // ── HEALTH ──────────────────────────────────────────────────────────────

    @GetMapping("/health")
    @Operation(summary = "Health check")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of(
            "status", "UP",
            "service", "IoT Alert Engine",
            "version", "1.0.0"
        ));
    }
}
