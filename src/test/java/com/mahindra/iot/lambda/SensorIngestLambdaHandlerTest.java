package com.mahindra.iot.lambda;

import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyRequestEvent;
import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyResponseEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SensorIngestLambdaHandlerTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Mock DynamoDbClient dynamo;
    @Mock SnsClient sns;
    @Mock SqsClient sqs;

    private SensorIngestLambdaHandler handler;

    @BeforeEach
    void setUp() {
        handler = new SensorIngestLambdaHandler(dynamo, sns, sqs,
                "arn:aws:sns:ap-south-1:000000000000:iot-alerts",
                "https://sqs.ap-south-1.amazonaws.com/000000000000/iot-events.fifo");
    }

    private APIGatewayProxyResponseEvent invoke(String body) {
        return handler.handleRequest(new APIGatewayProxyRequestEvent().withBody(body), null);
    }

    @SuppressWarnings("unchecked")
    private static <T> T captured(Consumer<?> consumer, T builder) {
        ((Consumer<T>) consumer).accept(builder);
        return builder;
    }

    @Test
    void normalReadingIsStoredWithoutAlert() throws Exception {
        APIGatewayProxyResponseEvent response = invoke("{\"deviceId\":\"DEV-1\",\"sensorType\":\"humidity\",\"value\":50}");

        assertThat(response.getStatusCode()).isEqualTo(201);
        JsonNode body = JSON.readTree(response.getBody());
        assertThat(body.get("status").asText()).isEqualTo("NORMAL");
        assertThat(body.get("alertFired").asBoolean()).isFalse();
        verify(dynamo).putItem(any(Consumer.class));
        verifyNoInteractions(sns, sqs);
    }

    @Test
    @SuppressWarnings("unchecked")
    void breachPublishesAlertAndSendsFifoMessage() throws Exception {
        APIGatewayProxyResponseEvent response = invoke("{\"deviceId\":\"DEV-9\",\"sensorType\":\"TEMPERATURE\",\"value\":55.5,\"unit\":\"C\"}");

        assertThat(response.getStatusCode()).isEqualTo(201);
        assertThat(JSON.readTree(response.getBody()).get("status").asText()).isEqualTo("CRITICAL");

        ArgumentCaptor<Consumer<PutItemRequest.Builder>> put = ArgumentCaptor.forClass(Consumer.class);
        verify(dynamo).putItem(put.capture());
        PutItemRequest item = captured(put.getValue(), PutItemRequest.builder()).build();
        assertThat(item.tableName()).isEqualTo("iot-sensor-events");
        assertThat(item.item().get("status").s()).isEqualTo("CRITICAL");
        assertThat(item.item().get("value").n()).isEqualTo("55.5");

        ArgumentCaptor<Consumer<PublishRequest.Builder>> publish = ArgumentCaptor.forClass(Consumer.class);
        verify(sns).publish(publish.capture());
        PublishRequest sent = captured(publish.getValue(), PublishRequest.builder()).build();
        JsonNode alert = JSON.readTree(sent.message());
        assertThat(alert.get("deviceId").asText()).isEqualTo("DEV-9");
        assertThat(alert.get("status").asText()).isEqualTo("CRITICAL");

        ArgumentCaptor<Consumer<SendMessageRequest.Builder>> send = ArgumentCaptor.forClass(Consumer.class);
        verify(sqs).sendMessage(send.capture());
        SendMessageRequest message = captured(send.getValue(), SendMessageRequest.builder()).build();
        assertThat(message.messageGroupId()).isEqualTo("DEV-9");
        assertThat(message.messageDeduplicationId()).isEqualTo(alert.get("alertId").asText());
    }

    @Test
    void lambdaAndApiShareThresholds() throws Exception {
        APIGatewayProxyResponseEvent response = invoke("{\"deviceId\":\"DEV-1\",\"sensorType\":\"MOTION\",\"value\":1}");

        assertThat(JSON.readTree(response.getBody()).get("status").asText()).isEqualTo("WARNING");
    }

    @Test
    void invalidInputIs400AndTouchesNoAwsService() {
        assertThat(invoke("not json").getStatusCode()).isEqualTo(400);
        assertThat(invoke(null).getStatusCode()).isEqualTo(400);
        assertThat(invoke("{\"sensorType\":\"TEMPERATURE\",\"value\":1}").getBody()).contains("deviceId is required");
        assertThat(invoke("{\"deviceId\":\"D\",\"value\":1}").getBody()).contains("sensorType is required");
        assertThat(invoke("{\"deviceId\":\"D\",\"sensorType\":\"CO2\"}").getBody()).contains("value is required");
        verifyNoInteractions(dynamo, sns, sqs);
    }

    @Test
    @SuppressWarnings("unchecked")
    void awsFailureIs500WithoutLeakingDetails() {
        when(dynamo.putItem(any(Consumer.class))).thenThrow(DynamoDbException.builder()
                .message("User arn:aws:iam::123:role/x is not authorized").build());

        APIGatewayProxyResponseEvent response = invoke("{\"deviceId\":\"D\",\"sensorType\":\"CO2\",\"value\":5000}");

        assertThat(response.getStatusCode()).isEqualTo(500);
        assertThat(response.getBody()).isEqualTo("{\"error\":\"Internal error\"}");
        verifyNoInteractions(sns, sqs);
    }
}
