package com.mahindra.iot;

import com.mahindra.iot.config.ThresholdConfig;
import com.mahindra.iot.model.SensorEvent;
import com.mahindra.iot.model.SensorIngestRequest;
import com.mahindra.iot.repository.SensorEventRepository;
import com.mahindra.iot.service.SensorEventService;
import com.mahindra.iot.service.SnsAlertService;
import com.mahindra.iot.service.SqsQueueService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.RedisTemplate;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SensorEventServiceTest {

    @Mock private SensorEventRepository repository;
    @Mock private SnsAlertService snsAlertService;
    @Mock private SqsQueueService sqsQueueService;
    @Mock private RedisTemplate<String, Object> redisTemplate;
    @Mock private ListOperations<String, Object> listOperations;

    @InjectMocks private SensorEventService sensorEventService;
    private final ThresholdConfig thresholdConfig = new ThresholdConfig();

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        when(redisTemplate.opsForList()).thenReturn(listOperations);
        when(listOperations.leftPush(anyString(), any())).thenReturn(1L);
        doNothing().when(listOperations).trim(anyString(), anyLong(), anyLong());
        when(sqsQueueService.enqueueEvent(any())).thenReturn("mock-sqs-id");
    }

    @Test
    @DisplayName("Normal temperature reading — no alert fired")
    void testNormalTemperature() {
        SensorIngestRequest request = new SensorIngestRequest();
        request.setDeviceId("DEV-001");
        request.setSensorType("TEMPERATURE");
        request.setValue(25.0);
        request.setLocation("Warehouse-A");

        doNothing().when(repository).save(any());
        SensorEvent result = sensorEventService.ingestEvent(request);

        assertEquals("NORMAL", result.getStatus());
        assertNull(result.getAlertId());
        verify(snsAlertService, never()).publishAlert(any());
    }

    @Test
    @DisplayName("Warning temperature (35°C+) — alert fired")
    void testWarningTemperature() {
        SensorIngestRequest request = new SensorIngestRequest();
        request.setDeviceId("DEV-001");
        request.setSensorType("TEMPERATURE");
        request.setValue(38.0);
        request.setLocation("Warehouse-A");

        doNothing().when(repository).save(any());
        when(snsAlertService.publishAlert(any())).thenReturn("sns-msg-id");
        when(sqsQueueService.enqueueAlert(any())).thenReturn("sqs-alert-id");

        SensorEvent result = sensorEventService.ingestEvent(request);

        assertEquals("WARNING", result.getStatus());
        verify(snsAlertService, times(1)).publishAlert(any());
        verify(sqsQueueService, times(1)).enqueueAlert(any());
    }

    @Test
    @DisplayName("Critical temperature (50°C+) — critical alert fired")
    void testCriticalTemperature() {
        SensorIngestRequest request = new SensorIngestRequest();
        request.setDeviceId("DEV-002");
        request.setSensorType("TEMPERATURE");
        request.setValue(55.0);
        request.setLocation("Server-Room");

        doNothing().when(repository).save(any());
        when(snsAlertService.publishAlert(any())).thenReturn("sns-critical-id");
        when(sqsQueueService.enqueueAlert(any())).thenReturn("sqs-critical-id");

        SensorEvent result = sensorEventService.ingestEvent(request);

        assertEquals("CRITICAL", result.getStatus());
        assertNotNull(result.getAlertId());
    }

    @Test
    @DisplayName("Threshold evaluation — all sensor types")
    void testThresholdEvaluation() {
        assertEquals("NORMAL",   thresholdConfig.evaluate("TEMPERATURE", 20.0));
        assertEquals("WARNING",  thresholdConfig.evaluate("TEMPERATURE", 40.0));
        assertEquals("CRITICAL", thresholdConfig.evaluate("TEMPERATURE", 55.0));
        assertEquals("NORMAL",   thresholdConfig.evaluate("CO2", 500.0));
        assertEquals("WARNING",  thresholdConfig.evaluate("CO2", 1500.0));
        assertEquals("CRITICAL", thresholdConfig.evaluate("CO2", 2500.0));
        assertEquals("WARNING",  thresholdConfig.evaluate("MOTION", 1.0));
        assertEquals("NORMAL",   thresholdConfig.evaluate("HUMIDITY", 50.0));
    }

    @Test
    @DisplayName("Event saved to DynamoDB on every ingest")
    void testDynamoSaveCalledOnEveryEvent() {
        SensorIngestRequest request = new SensorIngestRequest();
        request.setDeviceId("DEV-003");
        request.setSensorType("HUMIDITY");
        request.setValue(60.0);

        doNothing().when(repository).save(any());
        sensorEventService.ingestEvent(request);

        verify(repository, atLeastOnce()).save(any(SensorEvent.class));
    }

    @Test
    @DisplayName("Event always enqueued to SQS regardless of alert status")
    void testSqsAlwaysEnqueued() {
        SensorIngestRequest request = new SensorIngestRequest();
        request.setDeviceId("DEV-004");
        request.setSensorType("PRESSURE");
        request.setValue(1000.0);  // NORMAL — no alert

        doNothing().when(repository).save(any());
        sensorEventService.ingestEvent(request);

        verify(sqsQueueService, times(1)).enqueueEvent(any());
        verify(snsAlertService, never()).publishAlert(any());  // No alert for NORMAL
    }
}
