package com.mahindra.iot.model;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import lombok.Data;

@Data
public class SensorIngestRequest {

    @NotBlank(message = "deviceId is required")
    @Size(max = 128, message = "deviceId must be at most 128 characters")
    private String deviceId;

    @NotBlank(message = "sensorType is required")
    @Size(max = 64, message = "sensorType must be at most 64 characters")
    private String sensorType;   // TEMPERATURE | HUMIDITY | PRESSURE | CO2 | MOTION

    @NotNull(message = "value is required")
    private Double value;

    private String unit;
    private String location;
}
