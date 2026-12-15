package com.mahindra.iot;

import com.mahindra.iot.repository.SensorEventRepository;
import com.mahindra.iot.service.SnsAlertService;
import com.mahindra.iot.service.SqsQueueService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.web.servlet.MockMvc;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Full Spring context (real cache proxies) with Redis pointing at a closed port.
 *
 * <p>Proves the "Redis is best-effort" claim end to end: the @CacheEvict on ingest must not turn
 * an already-stored reading into a 500 (which would make the device resend it).
 */
@SpringBootTest(properties = {
        "spring.data.redis.host=localhost",
        "spring.data.redis.port=1",
        "spring.data.redis.timeout=300ms",
        "app.security.username=device",
        "app.security.password=test-password"
})
@AutoConfigureMockMvc
class RedisDownIngestTest {

    @MockBean
    DynamoDbClient dynamoDbClient;
    @MockBean
    SnsClient snsClient;
    @MockBean
    SqsClient sqsClient;
    @MockBean
    SensorEventRepository repository;
    @MockBean
    SnsAlertService snsAlertService;
    @MockBean
    SqsQueueService sqsQueueService;

    @Autowired
    MockMvc mvc;

    @Test
    void criticalReadingIsAcceptedAndAlertedWhileRedisIsDown() throws Exception {
        mvc.perform(post("/api/v1/sensor/ingest")
                        .with(httpBasic("device", "test-password"))
                        .contentType("application/json")
                        .content("{\"deviceId\":\"DEV-9\",\"sensorType\":\"TEMPERATURE\",\"value\":55}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("CRITICAL"))
                .andExpect(jsonPath("$.alertFired").value(true));

        verify(snsAlertService).publishAlert(any());
    }
}
