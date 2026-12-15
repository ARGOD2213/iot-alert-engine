package com.mahindra.iot.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Alert de-duplication ("cooldown"): at most one alert per device + sensor + severity per window.
 *
 * <ul>
 *   <li>The claim is a Redis {@code SET key value NX PX window}: atomic, so concurrent requests
 *   or multiple API instances fire exactly one alert per window.</li>
 *   <li>Escalation always gets through: a CRITICAL is never blocked by an active WARNING cooldown
 *   (different key). A WARNING is suppressed while a CRITICAL cooldown for the same
 *   device + sensor is active, so de-escalating readings do not page again.</li>
 *   <li>If Redis is unreachable the same rules run against an in-memory map (per instance), so
 *   alerting degrades to "may duplicate across instances" instead of "no alerts".</li>
 *   <li>{@link #release} removes a claim, used when the alert could not be published so the
 *   next breaching reading retries instead of being silenced for the whole window.</li>
 * </ul>
 */
@Service
@Slf4j
public class AlertCooldownService {

    static final String KEY_PREFIX = "alert:cooldown:";

    private final RedisTemplate<String, Object> redisTemplate;
    private final Duration window;
    private final Clock clock;
    private final Map<String, Instant> localClaims = new ConcurrentHashMap<>();

    @Autowired
    public AlertCooldownService(RedisTemplate<String, Object> redisTemplate,
                                @Value("${alert.cooldown.seconds:300}") long cooldownSeconds) {
        this(redisTemplate, Duration.ofSeconds(cooldownSeconds), Clock.systemUTC());
    }

    AlertCooldownService(RedisTemplate<String, Object> redisTemplate, Duration window, Clock clock) {
        this.redisTemplate = redisTemplate;
        this.window = window;
        this.clock = clock;
    }

    /** @return true if the caller should fire the alert, false if it is inside a cooldown window. */
    public boolean tryAcquire(String deviceId, String sensorType, String severity) {
        // A zero or negative window means "cooldown disabled": always alert.
        if (window.isZero() || window.isNegative()) {
            return true;
        }
        String key = key(deviceId, sensorType, severity);
        String criticalKey = key(deviceId, sensorType, "CRITICAL");
        boolean isWarning = "WARNING".equalsIgnoreCase(severity);

        try {
            // De-escalation: a WARNING while a CRITICAL is still in cooldown should not page again.
            if (isWarning && Boolean.TRUE.equals(redisTemplate.hasKey(criticalKey))) {
                return false;
            }
            // SET key value NX PX window - Redis does "set only if absent" as ONE atomic command,
            // so if two requests (or two API instances) race, exactly one gets true.
            // The PX expiry ends the cooldown by itself; nobody has to clean the key up.
            Boolean claimed = redisTemplate.opsForValue()
                    .setIfAbsent(key, clock.instant().toString(), window);
            return Boolean.TRUE.equals(claimed);
        } catch (RuntimeException e) {
            // Redis down: keep alerting with a per-instance map rather than stop alerting.
            log.warn("Redis unavailable for alert cooldown, using in-memory fallback: {}", e.getMessage());
            String blockingKey = null;
            if (isWarning) {
                blockingKey = criticalKey;
            }
            return tryAcquireLocally(key, blockingKey);
        }
    }

    public void release(String deviceId, String sensorType, String severity) {
        String key = key(deviceId, sensorType, severity);
        localClaims.remove(key);
        try {
            redisTemplate.delete(key);
        } catch (RuntimeException e) {
            log.warn("Could not release alert cooldown {}: {}", key, e.getMessage());
        }
    }

    /**
     * In-memory version of the Redis claim, used only while Redis is down.
     *
     * <p>{@code synchronized} makes "check the expiry, then write a new expiry" one step for
     * threads in this JVM, so two threads cannot both claim the same key. It does not protect
     * across several API instances - that is the accepted trade-off of the fallback.
     */
    private synchronized boolean tryAcquireLocally(String key, String blockingKey) {
        Instant now = clock.instant();
        if (blockingKey != null && isActive(localClaims.get(blockingKey), now)) {
            return false;
        }
        Instant currentExpiry = localClaims.get(key);
        if (isActive(currentExpiry, now)) {
            return false;
        }
        localClaims.put(key, now.plus(window));
        return true;
    }

    private static boolean isActive(Instant expiresAt, Instant now) {
        return expiresAt != null && expiresAt.isAfter(now);
    }

    static String key(String deviceId, String sensorType, String severity) {
        return KEY_PREFIX + deviceId + ":" + sensorType.toUpperCase(Locale.ROOT) + ":" + severity.toUpperCase(Locale.ROOT);
    }
}
