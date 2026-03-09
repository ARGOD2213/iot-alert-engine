package com.mahindra.iot.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Alert {
    private String alertId;
    private String deviceId;
    private String sensorType;
    private Double value;
    private Double threshold;
    private String severity;        // WARNING | CRITICAL
    private String message;
    private String timestamp;
    private String snsMessageId;
    private String sqsMessageId;
}
