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
        String requestId = "local";
        if (context != null) {
            requestId = context.getAwsRequestId();
        }
        log(context, "Lambda invoked: requestId=" + requestId);

        // 1. Parse and validate. Bad input is the caller's fault -> 400, nothing is written.
        SensorIngestRequest request;
        try {
            request = parseBody(event.getBody());
        } catch (Exception e) {
            return json(400, Map.of("error", "Malformed JSON request body"));
        }
        String validationError = validate(request);
        if (validationError != null) {
            return json(400, Map.of("error", validationError));
        }

        // 2. Evaluate, store, alert. Any AWS failure here -> 500 so API Gateway's caller retries.
        try {
            String timestamp = Instant.now().toString();
            String sensorType = request.getSensorType().trim().toUpperCase();
            String status = thresholds.evaluate(sensorType, request.getValue());

            saveEvent(request, sensorType, status, timestamp);

            String alertId = null;
            boolean breached = "WARNING".equals(status) || "CRITICAL".equals(status);
            if (breached) {
                alertId = publishAlert(request, sensorType, status, timestamp);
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

    private static SensorIngestRequest parseBody(String body) throws Exception {
        String json = body;
        if (json == null) {
            json = "";
        }
        return MAPPER.readValue(json, SensorIngestRequest.class);
    }

    private void saveEvent(SensorIngestRequest request, String sensorType, String status, String timestamp) {
        String location = request.getLocation();
        if (location == null) {
            location = "unknown";
        }
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("deviceId", attr(request.getDeviceId()));
        item.put("timestamp", attr(timestamp));
        item.put("sensorType", attr(sensorType));
        item.put("value", AttributeValue.builder().n(String.valueOf(request.getValue())).build());
        item.put("status", attr(status));
        item.put("location", attr(location));
        dynamo.putItem(putRequest -> putRequest.tableName(TABLE_NAME).item(item));
    }

    /** Sends the alert to SNS (people) and SQS (systems). Returns the new alert id. */
    private String publishAlert(SensorIngestRequest request, String sensorType, String status,
                                String timestamp) throws Exception {
        String alertId = UUID.randomUUID().toString();
        Map<String, Object> alert = new LinkedHashMap<>();
        alert.put("alertId", alertId);
        alert.put("deviceId", request.getDeviceId());
        alert.put("sensorType", sensorType);
        alert.put("value", request.getValue());
        alert.put("status", status);
        alert.put("timestamp", timestamp);
        String alertJson = MAPPER.writeValueAsString(alert);

        sns.publish(publishRequest -> publishRequest.topicArn(snsTopicArn)
                .subject("[IoT ALERT] " + status + " - " + sensorType)
                .message(alertJson));

        // The queue is FIFO: a group id is mandatory. Grouping by device keeps per-device order;
        // the alert id as deduplication id lets SQS drop an exact resend within 5 minutes.
        sqs.sendMessage(sendRequest -> sendRequest.queueUrl(sqsQueueUrl)
                .messageBody(alertJson)
                .messageGroupId(request.getDeviceId())
                .messageDeduplicationId(alertId));
        return alertId;
    }

    static String validate(SensorIngestRequest request) {
        if (request == null) {
            return "request body is required";
        }
        String deviceId = request.getDeviceId();
        if (deviceId == null || deviceId.isBlank()) {
            return "deviceId is required";
        }
        if (deviceId.length() > 128) {
            return "deviceId must be at most 128 characters";
        }
        String sensorType = request.getSensorType();
        if (sensorType == null || sensorType.isBlank()) {
            return "sensorType is required";
        }
        Double value = request.getValue();
        if (value == null || !Double.isFinite(value)) {
            return "value is required";
        }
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

    private static AttributeValue attr(String text) {
        return AttributeValue.builder().s(text).build();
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
