package com.mahindra.iot.lambda;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyRequestEvent;
import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyResponseEvent;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mahindra.iot.config.ThresholdConfig;
import com.mahindra.iot.model.SensorIngestRequest;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * AWS Lambda Handler — deployed as a serverless function.
 * Triggered via API Gateway POST /sensor/ingest
 * This is the SERVERLESS entry point (alternative to Spring Boot REST for pure Lambda deployment).
 *
 * <p>Uses the same {@link ThresholdConfig} as the Spring Boot API so both entry points always
 * agree on severity. AWS clients are created once per container (outside the handler) and can be
 * injected for tests.
 */
public class SensorIngestLambdaHandler
        implements RequestHandler<APIGatewayProxyRequestEvent, APIGatewayProxyResponseEvent> {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    private static final String TABLE_NAME = "iot-sensor-events";
    private static final Map<String, String> JSON_HEADERS = Map.of("Content-Type", "application/json");

    private final DynamoDbClient dynamo;
    private final SnsClient sns;
    private final SqsClient sqs;
    private final String snsTopicArn;
    private final String sqsQueueUrl;
    private final ThresholdConfig thresholds = new ThresholdConfig();

    /** Used by the Lambda runtime. */
    public SensorIngestLambdaHandler() {
        this(DefaultClients.DYNAMO, DefaultClients.SNS, DefaultClients.SQS,
                System.getenv("SNS_TOPIC_ARN"), System.getenv("SQS_QUEUE_URL"));
    }

    SensorIngestLambdaHandler(DynamoDbClient dynamo, SnsClient sns, SqsClient sqs,
                              String snsTopicArn, String sqsQueueUrl) {
        this.dynamo = dynamo;
        this.sns = sns;
        this.sqs = sqs;
        this.snsTopicArn = snsTopicArn;
        this.sqsQueueUrl = sqsQueueUrl;
    }

    @Override
    public APIGatewayProxyResponseEvent handleRequest(APIGatewayProxyRequestEvent event, Context context) {
        log(context, "Lambda invoked: requestId=" + (context != null ? context.getAwsRequestId() : "local"));

        SensorIngestRequest request;
        try {
            request = MAPPER.readValue(event.getBody() == null ? "" : event.getBody(), SensorIngestRequest.class);
        } catch (Exception e) {
            return json(400, Map.of("error", "Malformed JSON request body"));
        }
        String validationError = validate(request);
        if (validationError != null) {
            return json(400, Map.of("error", validationError));
        }

        try {
            String timestamp = Instant.now().toString();
            String sensorType = request.getSensorType().trim().toUpperCase();
            String status = thresholds.evaluate(sensorType, request.getValue());

            Map<String, AttributeValue> item = new HashMap<>();
            item.put("deviceId", attr(request.getDeviceId()));
            item.put("timestamp", attr(timestamp));
            item.put("sensorType", attr(sensorType));
            item.put("value", AttributeValue.builder().n(String.valueOf(request.getValue())).build());
            item.put("status", attr(status));
            item.put("location", attr(request.getLocation() != null ? request.getLocation() : "unknown"));
            dynamo.putItem(r -> r.tableName(TABLE_NAME).item(item));

            String alertId = null;
            if ("WARNING".equals(status) || "CRITICAL".equals(status)) {
                alertId = UUID.randomUUID().toString();
                Map<String, Object> alert = new LinkedHashMap<>();
                alert.put("alertId", alertId);
                alert.put("deviceId", request.getDeviceId());
                alert.put("sensorType", sensorType);
                alert.put("value", request.getValue());
                alert.put("status", status);
                alert.put("timestamp", timestamp);
                String alertMsg = MAPPER.writeValueAsString(alert);

                sns.publish(p -> p.topicArn(snsTopicArn)
                        .subject("[IoT ALERT] " + status + " - " + sensorType)
                        .message(alertMsg));

                // The queue is FIFO: a group id is mandatory; group by device to keep per-device order.
                String dedupId = alertId;
                sqs.sendMessage(m -> m.queueUrl(sqsQueueUrl)
                        .messageBody(alertMsg)
                        .messageGroupId(request.getDeviceId())
                        .messageDeduplicationId(dedupId));
                log(context, "Alert fired: " + status + " for device " + request.getDeviceId());
            }

            Map<String, Object> body = new LinkedHashMap<>();
            body.put("message", "Event ingested");
            body.put("deviceId", request.getDeviceId());
            body.put("status", status);
            body.put("alertFired", alertId != null);
            return json(201, body);
        } catch (Exception e) {
            // Log the cause; never echo internal error text back to the caller.
            log(context, "ERROR: " + e);
            return json(500, Map.of("error", "Internal error"));
        }
    }

    static String validate(SensorIngestRequest request) {
        if (request == null) return "request body is required";
        if (request.getDeviceId() == null || request.getDeviceId().isBlank()) return "deviceId is required";
        if (request.getDeviceId().length() > 128) return "deviceId must be at most 128 characters";
        if (request.getSensorType() == null || request.getSensorType().isBlank()) return "sensorType is required";
        if (request.getValue() == null || !Double.isFinite(request.getValue())) return "value is required";
        return null;
    }

    private static APIGatewayProxyResponseEvent json(int status, Map<String, ?> body) {
        String text;
        try {
            text = MAPPER.writeValueAsString(body);
        } catch (Exception e) {
            text = "{\"error\":\"Internal error\"}";
        }
        return new APIGatewayProxyResponseEvent().withStatusCode(status).withHeaders(JSON_HEADERS).withBody(text);
    }

    private static void log(Context context, String message) {
        if (context != null && context.getLogger() != null) {
            context.getLogger().log(message);
        }
    }

    private static AttributeValue attr(String val) {
        return AttributeValue.builder().s(val).build();
    }

    /** Lazily created so tests that inject clients never build real AWS clients. */
    private static final class DefaultClients {
        private static final Region REGION = Region.of(System.getenv().getOrDefault("AWS_REGION", "ap-south-1"));
        static final DynamoDbClient DYNAMO = DynamoDbClient.builder().region(REGION)
                .credentialsProvider(DefaultCredentialsProvider.create()).build();
        static final SnsClient SNS = SnsClient.builder().region(REGION)
                .credentialsProvider(DefaultCredentialsProvider.create()).build();
        static final SqsClient SQS = SqsClient.builder().region(REGION)
                .credentialsProvider(DefaultCredentialsProvider.create()).build();
    }
}
