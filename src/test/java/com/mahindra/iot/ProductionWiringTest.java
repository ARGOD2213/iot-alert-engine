package com.mahindra.iot;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Starts the application the way it runs on a server: the real AWS clients built by AwsConfig,
 * the real Redis connection and the real application.properties.
 *
 * Why this test exists: every other Spring test replaces the AWS clients with mocks. A mock skips
 * the code that builds the real client, so a bad region value, a missing property or a bean wiring
 * problem in AwsConfig would pass all tests and only fail when the app starts on the server.
 *
 * Nothing outside this machine is called. Redis is a throw-away Testcontainers container, the AWS
 * credentials are dummy values and every AWS endpoint points at a closed local port. Building an
 * SDK client never makes a network call, so startup must succeed without AWS being reachable.
 */
@SpringBootTest(properties = {
        "aws.region=ap-south-1",
        "app.security.password=startup-test-password"
})
@AutoConfigureMockMvc
@Testcontainers
class ProductionWiringTest {

    static {
        // Read by the AWS SDK itself (not by Spring), so they are system properties.
        System.setProperty("aws.accessKeyId", "dummy-access-key");
        System.setProperty("aws.secretAccessKey", "dummy-secret-key");
        System.setProperty("aws.endpointUrl", "http://localhost:9");
    }

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void redis(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @AfterAll
    static void clearAwsSystemProperties() {
        System.clearProperty("aws.accessKeyId");
        System.clearProperty("aws.secretAccessKey");
        System.clearProperty("aws.endpointUrl");
    }

    @Autowired
    DynamoDbClient dynamoDbClient;
    @Autowired
    DynamoDbEnhancedClient dynamoDbEnhancedClient;
    @Autowired
    SnsClient snsClient;
    @Autowired
    SqsClient sqsClient;
    @Autowired
    MockMvc mvc;

    @Test
    void contextStartsWithTheRealAwsClients() {
        assertThat(Mockito.mockingDetails(dynamoDbClient).isMock()).isFalse();
        assertThat(Mockito.mockingDetails(snsClient).isMock()).isFalse();
        assertThat(Mockito.mockingDetails(sqsClient).isMock()).isFalse();
        assertThat(dynamoDbEnhancedClient).isNotNull();
    }

    @Test
    void healthIsPublicAndIngestIsProtected() throws Exception {
        mvc.perform(get("/api/v1/health")).andExpect(status().isOk());
        mvc.perform(post("/api/v1/sensor/ingest")
                        .contentType("application/json")
                        .content("{\"deviceId\":\"D1\",\"sensorType\":\"TEMPERATURE\",\"value\":20}"))
                .andExpect(status().isUnauthorized());
    }
}
