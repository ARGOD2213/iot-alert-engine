package com.mahindra.iot.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mahindra.iot.model.Alert;
import com.mahindra.iot.model.SensorEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;

import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class SqsQueueService {

    private final SqsClient sqsClient;
    private final ObjectMapper objectMapper;

    @Value("${aws.sqs.queue.url}")
    private String queueUrl;

    @Value("${aws.sqs.dlq.url}")
    private String dlqUrl;

    /** Push sensor event to SQS for async processing */
    public String enqueueEvent(SensorEvent event) {
        try {
            String body = objectMapper.writeValueAsString(event);
            // FIFO rules: messages with the same group id are delivered in order, one at a time.
            // Same deduplication id within 5 minutes = SQS keeps only the first copy.
            // deviceId#timestamp is unique per reading, so a resend of the same reading is dropped.
            String deduplicationId = event.getDeviceId() + "#" + event.getTimestamp();
            SendMessageRequest request = SendMessageRequest.builder()
                    .queueUrl(queueUrl)
                    .messageBody(body)
                    .messageGroupId(event.getDeviceId())
                    .messageDeduplicationId(deduplicationId)
                    .build();

            SendMessageResponse response = sqsClient.sendMessage(request);
            log.info("Enqueued event to SQS: messageId={}", response.messageId());
            return response.messageId();

        } catch (Exception e) {
            log.error("SQS enqueue failed: {}", e.getMessage());
            throw new RuntimeException("SQS send failed", e);
        }
    }

    /** Push alert to SQS for downstream consumers (notifications, dashboards) */
    public String enqueueAlert(Alert alert) {
        try {
            String body = objectMapper.writeValueAsString(alert);
            SendMessageRequest request = SendMessageRequest.builder()
                    .queueUrl(queueUrl)
                    .messageBody(body)
                    // One group for all alerts = strict global order for alerts (but no parallelism).
                    .messageGroupId("ALERTS")
                    .messageDeduplicationId(alert.getAlertId())
                    .build();

            SendMessageResponse response = sqsClient.sendMessage(request);
            log.info("Alert enqueued to SQS: alertId={}, messageId={}", alert.getAlertId(), response.messageId());
            return response.messageId();

        } catch (Exception e) {
            log.error("SQS alert enqueue failed: {}", e.getMessage());
            throw new RuntimeException("SQS alert send failed", e);
        }
    }

    /** Poll and process SQS messages every 10 seconds */
    @Scheduled(fixedDelay = 10000)
    public void pollQueue() {
        if (queueUrl == null || queueUrl.isBlank() || queueUrl.contains("ACCOUNT_ID")) {
            log.debug("SQS queue URL not configured - skipping poll");
            return;
        }
        ReceiveMessageRequest request = ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .maxNumberOfMessages(10)
                .waitTimeSeconds(5)           // Long polling — reduces cost
                .visibilityTimeout(30)
                .build();

        List<Message> messages;
        try {
            messages = sqsClient.receiveMessage(request).messages();
        } catch (RuntimeException e) {
            // Keep the scheduler alive; the next poll retries.
            log.warn("SQS poll failed: {}", e.getMessage());
            return;
        }
        if (!messages.isEmpty()) {
            log.info("Polling SQS: {} messages received", messages.size());
        }

        for (Message message : messages) {
            try {
                processMessage(message);
                // Delete only after success. If we crash before this line, the message becomes
                // visible again after the visibility timeout and is retried (at-least-once).
                sqsClient.deleteMessage(DeleteMessageRequest.builder()
                        .queueUrl(queueUrl)
                        .receiptHandle(message.receiptHandle())
                        .build());
            } catch (Exception e) {
                // Not deleted -> back on the queue after 30 s; after maxReceiveCount it goes to the DLQ
                // (the redrive policy is configured on the queue in AWS, see scripts/setup-aws.sh).
                log.error("Failed to process SQS message {}: {}", message.messageId(), e.getMessage());
            }
        }
    }

    private void processMessage(Message message) {
        String body = message.body();
        String preview = body;
        if (body.length() > 100) {
            preview = body.substring(0, 100);
        }
        log.info("Processing SQS message: id={}, body={}", message.messageId(), preview);
        // Downstream processing logic — extend here for notification dispatch, archival etc.
    }
}
