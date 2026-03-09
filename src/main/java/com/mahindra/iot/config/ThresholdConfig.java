package com.mahindra.iot.config;

import lombok.Getter;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
@Getter
public class ThresholdConfig {

    // WARNING threshold | CRITICAL threshold
    public static final Map<String, double[]> THRESHOLDS = Map.of(
        "TEMPERATURE",  new double[]{35.0, 50.0},   // Celsius
        "HUMIDITY",     new double[]{70.0, 90.0},   // %
        "PRESSURE",     new double[]{1020.0, 1040.0}, // hPa
        "CO2",          new double[]{1000.0, 2000.0}, // ppm
        "MOTION",       new double[]{1.0, 1.0}        // 1 = detected
    );

    public String evaluate(String sensorType, double value) {
        double[] levels = THRESHOLDS.get(sensorType.toUpperCase());
        if (levels == null) return "NORMAL";
        if (value >= levels[1]) return "CRITICAL";
        if (value >= levels[0]) return "WARNING";
        return "NORMAL";
    }

    public double getWarningThreshold(String sensorType) {
        double[] levels = THRESHOLDS.get(sensorType.toUpperCase());
        return levels != null ? levels[0] : 0;
    }
}
