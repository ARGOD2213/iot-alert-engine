package com.mahindra.iot;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.ApplicationContext;
import org.springframework.test.web.servlet.MockMvc;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Boots the full application context with the AWS clients replaced by mocks. Guards against
 * wiring regressions and proves the service starts without a relational database.
 */
@SpringBootTest
@AutoConfigureMockMvc
class ApplicationContextSmokeTest {

    @MockBean
    DynamoDbClient dynamoDbClient;
    @MockBean
    SnsClient snsClient;
    @MockBean
    SqsClient sqsClient;

    @Autowired
    ApplicationContext context;
    @Autowired
    MockMvc mvc;

    @Test
    void contextStartsWithoutADataSource() {
        assertThat(context.getBeanNamesForType(DataSource.class)).isEmpty();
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
