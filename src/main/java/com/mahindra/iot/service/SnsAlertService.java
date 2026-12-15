package com.mahindra.iot.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mahindra.iot.model.Alert;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.MessageAttributeValue;
import software.amazon.awssdk.services.sns.model.PublishRequest;
import software.amazon.awssdk.services.sns.model.PublishResponse;

import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class SnsAlertService {

    private final SnsClient snsClient;
    private final ObjectMapper objectMapper;

    @Value("${aws.sns.topic.arn}")
    private String topicArn;

    public String publishAlert(Alert alert) {
        try {
            String message = objectMapper.writeValueAsString(alert);

            PublishRequest request = PublishRequest.builder()
                    .topicArn(topicArn)
                    .subject("[IoT ALERT] " + alert.getSeverity() + " — " + alert.getSensorType()
                             + " on device " + alert.getDeviceId())
                    .message(message)
                    // Message attributes let SNS subscriptions filter, e.g. "only CRITICAL to SMS".
                    .messageAttributes(Map.of(
                        "severity", stringAttribute(alert.getSeverity()),
                        "sensorType", stringAttribute(alert.getSensorType()),
                        "deviceId", stringAttribute(alert.getDeviceId())
                    ))
                    .build();

            PublishResponse response = snsClient.publish(request);
            log.info("SNS alert published: messageId={}, severity={}", response.messageId(), alert.getSeverity());
            return response.messageId();

        } catch (Exception e) {
            log.error("Failed to publish SNS alert for device {}: {}", alert.getDeviceId(), e.getMessage());
            // Rethrow so SensorEventService knows the page did not go out and releases the cooldown.
            throw new RuntimeException("SNS publish failed", e);
        }
    }

    private static MessageAttributeValue stringAttribute(String value) {
        return MessageAttributeValue.builder()
                .dataType("String")
                .stringValue(value)
                .build();
    }
}
