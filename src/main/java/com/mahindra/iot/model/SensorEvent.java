package com.mahindra.iot.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.*;

import java.time.Instant;

@DynamoDbBean
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SensorEvent {

    private String deviceId;          // Partition key
    private String timestamp;         // Sort key (ISO-8601)
    private String sensorType;        // TEMPERATURE | HUMIDITY | PRESSURE | CO2 | MOTION
    private Double value;
    private String unit;
    private String location;
    private String status;            // NORMAL | WARNING | CRITICAL | ALERT_SENT
    private String alertId;           // Set when SNS alert fired
    private Boolean alertSuppressed;  // true when a breach was inside the alert cooldown window
    private Double thresholdValue;
    private String processedAt;

    @DynamoDbPartitionKey
    public String getDeviceId() { return deviceId; }

    @DynamoDbSortKey
    public String getTimestamp() { return timestamp; }

    @DynamoDbSecondaryPartitionKey(indexNames = "status-index")
    public String getStatus() { return status; }

    @DynamoDbSecondaryPartitionKey(indexNames = "sensorType-index")
    public String getSensorType() { return sensorType; }
}
