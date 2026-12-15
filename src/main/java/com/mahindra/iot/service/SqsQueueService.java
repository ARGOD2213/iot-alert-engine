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
import software.amazon.awssdk.services.sqs.model.*;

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
            SendMessageRequest request = SendMessageRequest.builder()
                    .queueUrl(queueUrl)
                    .messageBody(body)
                    .messageGroupId(event.getDeviceId())           // FIFO queue — group by device
                    .messageDeduplicationId(event.getDeviceId()
                            + "#" + event.getTimestamp())          // dedup key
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

        for (Message msg : messages) {
            try {
                processMessage(msg);
                // Delete on success
                sqsClient.deleteMessage(DeleteMessageRequest.builder()
                        .queueUrl(queueUrl)
                        .receiptHandle(msg.receiptHandle())
                        .build());
            } catch (Exception e) {
                log.error("Failed to process SQS message {}: {}", msg.messageId(), e.getMessage());
                // Message will return to queue after visibility timeout
            }
        }
    }

    private void processMessage(Message message) {
        log.info("Processing SQS message: id={}, body={}", message.messageId(),
                message.body().substring(0, Math.min(100, message.body().length())));
        // Downstream processing logic — extend here for notification dispatch, archival etc.
    }
}
