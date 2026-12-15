package com.mahindra.iot.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class ThresholdConfigTest {

    private final ThresholdConfig config = new ThresholdConfig();

    @ParameterizedTest(name = "{0}={1} -> {2}")
    @CsvSource({
            "TEMPERATURE, 20.0, NORMAL",
            "TEMPERATURE, 34.99, NORMAL",
            "TEMPERATURE, 35.0, WARNING",
            "TEMPERATURE, 49.99, WARNING",
            "TEMPERATURE, 50.0, CRITICAL",
            "TEMPERATURE, -10.0, NORMAL",
            "HUMIDITY, 69.9, NORMAL",
            "HUMIDITY, 70.0, WARNING",
            "HUMIDITY, 90.0, CRITICAL",
            "PRESSURE, 1019.9, NORMAL",
            "PRESSURE, 1020.0, WARNING",
            "PRESSURE, 1040.0, CRITICAL",
            "CO2, 500.0, NORMAL",
            "CO2, 1500.0, WARNING",
            "CO2, 2500.0, CRITICAL",
            "MOTION, 0.0, NORMAL",
            "MOTION, 1.0, WARNING",
            "MOTION, 5.0, WARNING"
    })
    void evaluatesInclusiveBoundaries(String sensorType, double value, String expected) {
        assertThat(config.evaluate(sensorType, value)).isEqualTo(expected);
    }

    @Test
    void sensorTypeIsCaseAndWhitespaceInsensitive() {
        assertThat(config.evaluate(" temperature ", 55)).isEqualTo("CRITICAL");
        assertThat(config.evaluate("Co2", 1000)).isEqualTo("WARNING");
    }

    @Test
    void unknownOrMissingSensorTypeNeverAlerts() {
        assertThat(config.evaluate("VIBRATION", 1e9)).isEqualTo("NORMAL");
        assertThat(config.evaluate(null, 1e9)).isEqualTo("NORMAL");
        assertThat(config.isKnownSensorType("VIBRATION")).isFalse();
        assertThat(config.getWarningThreshold("VIBRATION")).isZero();
    }

    @Test
    void nanIsNormal() {
        assertThat(config.evaluate("TEMPERATURE", Double.NaN)).isEqualTo("NORMAL");
    }

    @Test
    void exposesThresholds() {
        assertThat(config.getWarningThreshold("TEMPERATURE")).isEqualTo(35.0);
        assertThat(config.getCriticalThreshold("TEMPERATURE")).isEqualTo(50.0);
        assertThat(config.getCriticalThreshold("MOTION")).isZero(); // binary sensor has no critical level
    }
}
