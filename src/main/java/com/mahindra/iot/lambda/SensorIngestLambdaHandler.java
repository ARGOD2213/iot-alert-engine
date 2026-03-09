package com.mahindra.iot.lambda;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyRequestEvent;
import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyResponseEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mahindra.iot.model.SensorIngestRequest;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * AWS Lambda Handler — deployed as a serverless function.
 * Triggered via API Gateway POST /sensor/ingest
 * This is the SERVERLESS entry point (alternative to Spring Boot REST for pure Lambda deployment).
 */
public class SensorIngestLambdaHandler
        implements RequestHandler<APIGatewayProxyRequestEvent, APIGatewayProxyResponseEvent> {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String REGION = System.getenv().getOrDefault("AWS_REGION", "ap-south-1");
    private static final String SNS_TOPIC_ARN = System.getenv("SNS_TOPIC_ARN");
    private static final String SQS_QUEUE_URL = System.getenv("SQS_QUEUE_URL");

    private static final DynamoDbClient DYNAMO = DynamoDbClient.builder()
            .region(Region.of(REGION))
            .credentialsProvider(DefaultCredentialsProvider.create())
            .build();

    private static final SnsClient SNS = SnsClient.builder()
            .region(Region.of(REGION))
            .credentialsProvider(DefaultCredentialsProvider.create())
            .build();

    private static final SqsClient SQS = SqsClient.builder()
            .region(Region.of(REGION))
            .credentialsProvider(DefaultCredentialsProvider.create())
            .build();

    @Override
    public APIGatewayProxyResponseEvent handleRequest(APIGatewayProxyRequestEvent event, Context context) {
        context.getLogger().log("Lambda invoked: requestId=" + context.getAwsRequestId());

        try {
            SensorIngestRequest request = MAPPER.readValue(event.getBody(), SensorIngestRequest.class);
            String timestamp = Instant.now().toString();
            String status = evaluateThreshold(request.getSensorType(), request.getValue());

            // Build DynamoDB item
            Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> item = new HashMap<>();
            item.put("deviceId", attr(request.getDeviceId()));
            item.put("timestamp", attr(timestamp));
            item.put("sensorType", attr(request.getSensorType()));
            item.put("value", attrN(String.valueOf(request.getValue())));
            item.put("status", attr(status));
            item.put("location", attr(request.getLocation() != null ? request.getLocation() : "unknown"));

            DYNAMO.putItem(r -> r.tableName("iot-sensor-events").item(item));

            // Fire SNS alert if threshold breached
            String alertId = null;
            if ("WARNING".equals(status) || "CRITICAL".equals(status)) {
                alertId = UUID.randomUUID().toString();
                String alertMsg = String.format(
                    "{\"alertId\":\"%s\",\"deviceId\":\"%s\",\"sensorType\":\"%s\",\"value\":%.2f,\"status\":\"%s\",\"timestamp\":\"%s\"}",
                    alertId, request.getDeviceId(), request.getSensorType(), request.getValue(), status, timestamp
                );
                SNS.publish(p -> p.topicArn(SNS_TOPIC_ARN)
                        .subject("[IoT ALERT] " + status + " — " + request.getSensorType())
                        .message(alertMsg));

                SQS.sendMessage(m -> m.queueUrl(SQS_QUEUE_URL).messageBody(alertMsg));
                context.getLogger().log("Alert fired: " + status + " for device " + request.getDeviceId());
            }

            String responseBody = String.format(
                "{\"message\":\"Event ingested\",\"deviceId\":\"%s\",\"status\":\"%s\",\"alertFired\":%b}",
                request.getDeviceId(), status, alertId != null
            );

            return new APIGatewayProxyResponseEvent()
                    .withStatusCode(201)
                    .withHeaders(Map.of("Content-Type", "application/json"))
                    .withBody(responseBody);

        } catch (Exception e) {
            context.getLogger().log("ERROR: " + e.getMessage());
            return new APIGatewayProxyResponseEvent()
                    .withStatusCode(500)
                    .withBody("{\"error\":\"" + e.getMessage() + "\"}");
        }
    }

    private String evaluateThreshold(String sensorType, double value) {
        return switch (sensorType.toUpperCase()) {
            case "TEMPERATURE" -> value >= 50 ? "CRITICAL" : value >= 35 ? "WARNING" : "NORMAL";
            case "HUMIDITY"    -> value >= 90 ? "CRITICAL" : value >= 70 ? "WARNING" : "NORMAL";
            case "CO2"         -> value >= 2000 ? "CRITICAL" : value >= 1000 ? "WARNING" : "NORMAL";
            case "PRESSURE"    -> value >= 1040 ? "CRITICAL" : value >= 1020 ? "WARNING" : "NORMAL";
            case "MOTION"      -> value >= 1 ? "WARNING" : "NORMAL";
            default            -> "NORMAL";
        };
    }

    private software.amazon.awssdk.services.dynamodb.model.AttributeValue attr(String val) {
        return software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().s(val).build();
    }

    private software.amazon.awssdk.services.dynamodb.model.AttributeValue attrN(String val) {
        return software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().n(val).build();
    }
}
