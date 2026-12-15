package com.mahindra.iot.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AlertCooldownServiceTest {

    private static final Duration WINDOW = Duration.ofMinutes(5);

    @Mock RedisTemplate<String, Object> redis;
    @Mock ValueOperations<String, Object> values;

    private MutableClock clock;
    private AlertCooldownService service;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        service = new AlertCooldownService(redis, WINDOW, clock);
        lenient().when(redis.opsForValue()).thenReturn(values);
    }

    @Test
    void firstBreachClaimsTheWindowAtomically() {
        when(values.setIfAbsent(eq("alert:cooldown:DEV-1:TEMPERATURE:WARNING"), any(), eq(WINDOW))).thenReturn(true);

        assertThat(service.tryAcquire("DEV-1", "temperature", "WARNING")).isTrue();
    }

    @Test
    void repeatInsideWindowIsSuppressed() {
        when(values.setIfAbsent(anyString(), any(), eq(WINDOW))).thenReturn(false);

        assertThat(service.tryAcquire("DEV-1", "TEMPERATURE", "CRITICAL")).isFalse();
    }

    @Test
    void warningIsSuppressedWhileCriticalCooldownIsActive() {
        when(redis.hasKey("alert:cooldown:DEV-1:TEMPERATURE:CRITICAL")).thenReturn(true);

        assertThat(service.tryAcquire("DEV-1", "TEMPERATURE", "WARNING")).isFalse();
        verify(values, never()).setIfAbsent(anyString(), any(), any(Duration.class));
    }

    @Test
    void criticalIsNotBlockedByAnActiveWarning() {
        when(values.setIfAbsent(eq("alert:cooldown:DEV-1:TEMPERATURE:CRITICAL"), any(), eq(WINDOW))).thenReturn(true);

        assertThat(service.tryAcquire("DEV-1", "TEMPERATURE", "CRITICAL")).isTrue();
        verify(redis, never()).hasKey(anyString());
    }

    @Test
    void releaseDeletesTheClaim() {
        service.release("DEV-1", "TEMPERATURE", "CRITICAL");

        verify(redis).delete("alert:cooldown:DEV-1:TEMPERATURE:CRITICAL");
    }

    @Test
    void zeroWindowDisablesCooldown() {
        AlertCooldownService disabled = new AlertCooldownService(redis, Duration.ZERO, clock);

        assertThat(disabled.tryAcquire("DEV-1", "TEMPERATURE", "CRITICAL")).isTrue();
        assertThat(disabled.tryAcquire("DEV-1", "TEMPERATURE", "CRITICAL")).isTrue();
        verifyNoInteractions(redis);
    }

    @Test
    void redisOutageFallsBackToInMemoryWindow() {
        when(redis.opsForValue()).thenThrow(new RedisConnectionFailureException("down"));
        lenient().when(redis.hasKey(anyString())).thenThrow(new RedisConnectionFailureException("down"));

        assertThat(service.tryAcquire("DEV-1", "TEMPERATURE", "CRITICAL")).isTrue();
        assertThat(service.tryAcquire("DEV-1", "TEMPERATURE", "CRITICAL")).isFalse();
        assertThat(service.tryAcquire("DEV-1", "TEMPERATURE", "WARNING")).isFalse(); // critical active
        assertThat(service.tryAcquire("DEV-2", "TEMPERATURE", "CRITICAL")).isTrue();  // other device

        clock.advance(WINDOW.plusSeconds(1));
        assertThat(service.tryAcquire("DEV-1", "TEMPERATURE", "CRITICAL")).isTrue();
        assertThat(service.tryAcquire("DEV-1", "TEMPERATURE", "WARNING")).isFalse();
    }

    @Test
    void inMemoryReleaseAllowsImmediateRetry() {
        when(redis.opsForValue()).thenThrow(new RedisConnectionFailureException("down"));
        when(redis.delete(anyString())).thenThrow(new RedisConnectionFailureException("down"));

        assertThat(service.tryAcquire("DEV-1", "CO2", "CRITICAL")).isTrue();
        service.release("DEV-1", "CO2", "CRITICAL");
        assertThat(service.tryAcquire("DEV-1", "CO2", "CRITICAL")).isTrue();
    }

    static final class MutableClock extends Clock {
        private Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
