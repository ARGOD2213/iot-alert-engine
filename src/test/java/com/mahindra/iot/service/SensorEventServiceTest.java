package com.mahindra.iot.service;

import com.mahindra.iot.config.ThresholdConfig;
import com.mahindra.iot.model.Alert;
import com.mahindra.iot.model.SensorEvent;
import com.mahindra.iot.model.SensorIngestRequest;
import com.mahindra.iot.repository.SensorEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.RedisTemplate;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SensorEventServiceTest {

    @Mock SensorEventRepository repository;
    @Mock SnsAlertService snsAlertService;
    @Mock SqsQueueService sqsQueueService;
    @Mock RedisTemplate<String, Object> redisTemplate;
    @Mock ListOperations<String, Object> listOperations;
    @Mock HashOperations<String, Object, Object> hashOperations;
    @Mock AlertCooldownService cooldown;

    private SensorEventService service;

    @BeforeEach
    void setUp() {
        service = new SensorEventService(repository, new ThresholdConfig(), snsAlertService, sqsQueueService,
                redisTemplate, cooldown);
        lenient().when(redisTemplate.opsForList()).thenReturn(listOperations);
        lenient().doReturn(hashOperations).when(redisTemplate).opsForHash();
        lenient().when(cooldown.tryAcquire(anyString(), anyString(), anyString())).thenReturn(true);
        lenient().when(snsAlertService.publishAlert(any())).thenReturn("sns-id");
        lenient().when(sqsQueueService.enqueueAlert(any())).thenReturn("sqs-alert-id");
        lenient().when(sqsQueueService.enqueueEvent(any())).thenReturn("sqs-event-id");
    }

    private static SensorIngestRequest request(String device, String type, double value) {
        SensorIngestRequest request = new SensorIngestRequest();
        request.setDeviceId(device);
        request.setSensorType(type);
        request.setValue(value);
        request.setLocation("Warehouse-A");
        return request;
    }

    @Test
    @DisplayName("Normal reading: stored, cached, enqueued, no alert")
    void normalReading() {
        SensorEvent result = service.ingestEvent(request("DEV-001", "temperature", 25.0));

        assertThat(result.getStatus()).isEqualTo("NORMAL");
        assertThat(result.getSensorType()).isEqualTo("TEMPERATURE");
        assertThat(result.getAlertId()).isNull();
        verify(repository, times(1)).save(result);
        verify(listOperations).leftPush("live:events", result);
        verify(listOperations).trim("live:events", 0, 49);
        verify(sqsQueueService).enqueueEvent(result);
        verify(snsAlertService, never()).publishAlert(any());
        verify(cooldown, never()).tryAcquire(anyString(), anyString(), anyString());
    }

    @Test
    @DisplayName("Warning reading fires SNS + SQS alert and caches latest alert")
    void warningReadingFiresAlert() {
        SensorEvent result = service.ingestEvent(request("DEV-001", "TEMPERATURE", 38.0));

        assertThat(result.getStatus()).isEqualTo("WARNING");
        assertThat(result.getAlertId()).isNotBlank();
        assertThat(result.getThresholdValue()).isEqualTo(35.0);
        ArgumentCaptor<Alert> alert = ArgumentCaptor.forClass(Alert.class);
        verify(snsAlertService).publishAlert(alert.capture());
        assertThat(alert.getValue().getSeverity()).isEqualTo("WARNING");
        assertThat(alert.getValue().getMessage()).contains("DEV-001").contains("38.00");
        verify(sqsQueueService).enqueueAlert(any());
        verify(hashOperations).put("alerts:latest", "DEV-001", alert.getValue());
        verify(repository, times(2)).save(result);
    }

    @Test
    @DisplayName("Critical alert records the critical threshold")
    void criticalReadingUsesCriticalThreshold() {
        SensorEvent result = service.ingestEvent(request("DEV-002", "TEMPERATURE", 55.0));

        assertThat(result.getStatus()).isEqualTo("CRITICAL");
        assertThat(result.getThresholdValue()).isEqualTo(50.0);
        verify(cooldown).tryAcquire("DEV-002", "TEMPERATURE", "CRITICAL");
    }

    @Test
    @DisplayName("Breach inside cooldown is stored but not alerted")
    void breachInsideCooldownIsSuppressed() {
        when(cooldown.tryAcquire("DEV-001", "TEMPERATURE", "WARNING")).thenReturn(false);

        SensorEvent result = service.ingestEvent(request("DEV-001", "TEMPERATURE", 38.0));

        assertThat(result.getStatus()).isEqualTo("WARNING");
        assertThat(result.getAlertSuppressed()).isTrue();
        assertThat(result.getAlertId()).isNull();
        verify(snsAlertService, never()).publishAlert(any());
        verify(sqsQueueService, never()).enqueueAlert(any());
        verify(repository, times(1)).save(result);
        verify(sqsQueueService).enqueueEvent(result);
    }

    @Test
    @DisplayName("SNS failure releases the cooldown and does not fail the ingest")
    void snsFailureReleasesCooldown() {
        when(snsAlertService.publishAlert(any())).thenThrow(new RuntimeException("SNS publish failed"));

        SensorEvent result = service.ingestEvent(request("DEV-001", "CO2", 2500.0));

        assertThat(result.getStatus()).isEqualTo("CRITICAL");
        verify(cooldown).release("DEV-001", "CO2", "CRITICAL");
        verify(sqsQueueService).enqueueAlert(any()); // still sent to the backup channel
    }

    @Test
    @DisplayName("Redis outage does not fail the ingest")
    void redisOutageIsTolerated() {
        when(redisTemplate.opsForList()).thenThrow(new RedisConnectionFailureException("down"));
        doThrow(new RedisConnectionFailureException("down")).when(redisTemplate).opsForHash();

        SensorEvent result = service.ingestEvent(request("DEV-001", "TEMPERATURE", 55.0));

        assertThat(result.getAlertId()).isNotBlank();
        verify(snsAlertService).publishAlert(any());
    }

    @Test
    @DisplayName("SQS failures after the event is stored do not fail the ingest")
    void sqsFailuresAreTolerated() {
        when(sqsQueueService.enqueueEvent(any())).thenThrow(new RuntimeException("SQS send failed"));
        when(sqsQueueService.enqueueAlert(any())).thenThrow(new RuntimeException("SQS alert send failed"));

        SensorEvent result = service.ingestEvent(request("DEV-001", "HUMIDITY", 95.0));

        assertThat(result.getStatus()).isEqualTo("CRITICAL");
        assertThat(result.getAlertId()).isNotBlank();
    }

    @Test
    @DisplayName("DynamoDB failure fails the ingest before any alert is sent")
    void persistenceFailureFailsFast() {
        doThrow(new RuntimeException("DynamoDB unavailable")).when(repository).save(any());

        assertThatThrownBy(() -> service.ingestEvent(request("DEV-001", "TEMPERATURE", 55.0)))
                .hasMessageContaining("DynamoDB unavailable");
        verify(snsAlertService, never()).publishAlert(any());
        verify(cooldown, never()).tryAcquire(anyString(), anyString(), anyString());
    }

    @Test
    @DisplayName("Device stats aggregate severities")
    void deviceStats() {
        when(repository.findByDeviceId("DEV-001")).thenReturn(List.of(
                SensorEvent.builder().status("CRITICAL").value(55.0).timestamp("t3").build(),
                SensorEvent.builder().status("WARNING").value(40.0).timestamp("t2").build(),
                SensorEvent.builder().status("NORMAL").value(25.0).timestamp("t1").build()));

        var stats = service.getDeviceStats("DEV-001");

        assertThat(stats).containsEntry("totalEvents", 3).containsEntry("warnings", 1L)
                .containsEntry("criticals", 1L).containsEntry("averageValue", 40.0)
                .containsEntry("latestEvent", "t3");
    }
}
