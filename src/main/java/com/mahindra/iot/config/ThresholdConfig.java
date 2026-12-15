package com.mahindra.iot.config;

import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.Map;

/**
 * Single source of truth for sensor thresholds, used by both the Spring Boot API and
 * {@code SensorIngestLambdaHandler}. Plain Java (no Spring dependencies) so the Lambda can
 * instantiate it directly.
 *
 * <p>Boundaries are inclusive: a value equal to the WARNING threshold is WARNING, a value equal
 * to the CRITICAL threshold is CRITICAL. Unknown sensor types are NORMAL (never alert on data we
 * cannot interpret). MOTION is a binary security signal and is capped at WARNING.
 */
@Component
public class ThresholdConfig {

    /** WARNING threshold, CRITICAL threshold. */
    public static final Map<String, double[]> THRESHOLDS = Map.of(
        "TEMPERATURE",  new double[]{35.0, 50.0},      // Celsius
        "HUMIDITY",     new double[]{70.0, 90.0},      // %
        "PRESSURE",     new double[]{1020.0, 1040.0},  // hPa
        "CO2",          new double[]{1000.0, 2000.0},  // ppm
        "MOTION",       new double[]{1.0, Double.POSITIVE_INFINITY} // 1 = detected, never CRITICAL
    );

    public String evaluate(String sensorType, double value) {
        double[] levels = levels(sensorType);
        if (levels == null || Double.isNaN(value)) {
            return "NORMAL";
        }
        if (value >= levels[1]) return "CRITICAL";
        if (value >= levels[0]) return "WARNING";
        return "NORMAL";
    }

    public double getWarningThreshold(String sensorType) {
        double[] levels = levels(sensorType);
        return levels != null ? levels[0] : 0;
    }

    public double getCriticalThreshold(String sensorType) {
        double[] levels = levels(sensorType);
        return levels != null && Double.isFinite(levels[1]) ? levels[1] : 0;
    }

    public boolean isKnownSensorType(String sensorType) {
        return levels(sensorType) != null;
    }

    private static double[] levels(String sensorType) {
        if (sensorType == null) {
            return null;
        }
        return THRESHOLDS.get(sensorType.trim().toUpperCase(Locale.ROOT));
    }
}
