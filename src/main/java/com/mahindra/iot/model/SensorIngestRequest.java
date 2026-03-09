package com.mahindra.iot.model;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

@Data
public class SensorIngestRequest {

    @NotBlank(message = "deviceId is required")
    private String deviceId;

    @NotBlank(message = "sensorType is required")
    private String sensorType;   // TEMPERATURE | HUMIDITY | PRESSURE | CO2 | MOTION

    @NotNull(message = "value is required")
    private Double value;

    private String unit;
    private String location;
}
