package com.mahindra.iot.config;

import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.Map;

/**
 * Single source of truth for sensor thresholds, used by both the Spring Boot API and
 * {@code SensorIngestLambdaHandler}. Plain Java (no Spring dependencies) so the Lambda can
 * create it with {@code new ThresholdConfig()}.
 *
 * <p>Rules:
 * <ul>
 *   <li>Boundaries are inclusive: a value equal to the WARNING threshold is WARNING, a value equal
 *   to the CRITICAL threshold is CRITICAL.</li>
 *   <li>Unknown sensor types are NORMAL: we never alert on data we cannot interpret.</li>
 *   <li>MOTION is a binary security signal (1 = detected) and is capped at WARNING.</li>
 * </ul>
 */
@Component
public class ThresholdConfig {

    public static final String NORMAL = "NORMAL";
    public static final String WARNING = "WARNING";
    public static final String CRITICAL = "CRITICAL";

    /** The two limits for one sensor type. */
    public record Levels(double warning, double critical) {
    }

    public static final Map<String, Levels> THRESHOLDS = Map.of(
        "TEMPERATURE", new Levels(35.0, 50.0),      // Celsius
        "HUMIDITY",    new Levels(70.0, 90.0),      // %
        "PRESSURE",    new Levels(1020.0, 1040.0),  // hPa
        "CO2",         new Levels(1000.0, 2000.0),  // ppm
        "MOTION",      new Levels(1.0, Double.POSITIVE_INFINITY) // never CRITICAL
    );

    /** @return NORMAL, WARNING or CRITICAL for this reading. */
    public String evaluate(String sensorType, double value) {
        Levels levels = findLevels(sensorType);
        if (levels == null) {
            return NORMAL;
        }
        if (Double.isNaN(value)) {
            return NORMAL;
        }
        if (value >= levels.critical()) {
            return CRITICAL;
        }
        if (value >= levels.warning()) {
            return WARNING;
        }
        return NORMAL;
    }

    public double getWarningThreshold(String sensorType) {
        Levels levels = findLevels(sensorType);
        if (levels == null) {
            return 0;
        }
        return levels.warning();
    }

    public double getCriticalThreshold(String sensorType) {
        Levels levels = findLevels(sensorType);
        if (levels == null) {
            return 0;
        }
        // MOTION has no CRITICAL level (infinity); report 0 instead of an infinite number.
        if (Double.isInfinite(levels.critical())) {
            return 0;
        }
        return levels.critical();
    }

    /** The threshold that was crossed: the CRITICAL limit for CRITICAL, otherwise the WARNING limit. */
    public double getThresholdForStatus(String sensorType, String status) {
        if (CRITICAL.equals(status)) {
            return getCriticalThreshold(sensorType);
        }
        return getWarningThreshold(sensorType);
    }

    public boolean isKnownSensorType(String sensorType) {
        return findLevels(sensorType) != null;
    }

    private static Levels findLevels(String sensorType) {
        if (sensorType == null) {
            return null;
        }
        String normalisedType = sensorType.trim().toUpperCase(Locale.ROOT);
        return THRESHOLDS.get(normalisedType);
    }
}
