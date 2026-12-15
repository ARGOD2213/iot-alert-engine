package com.mahindra.iot.service;

import com.mahindra.iot.config.RedisConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs the cooldown against a real Redis to prove the SET NX PX claim is atomic and expires. */
@Testcontainers(disabledWithoutDocker = true)
class AlertCooldownRedisIntegrationTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
            .withExposedPorts(6379);

    private static LettuceConnectionFactory connectionFactory;
    private static RedisTemplate<String, Object> template;

    @BeforeAll
    static void connect() {
        connectionFactory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration(REDIS.getHost(), REDIS.getMappedPort(6379)));
        connectionFactory.afterPropertiesSet();
        template = new RedisConfig().redisTemplate(connectionFactory);
        template.afterPropertiesSet();
    }

    @AfterAll
    static void disconnect() {
        connectionFactory.destroy();
    }

    @BeforeEach
    void flush() {
        template.execute(connection -> {
            connection.serverCommands().flushAll();
            return null;
        }, true);
    }

    @Test
    void concurrentBreachesFireExactlyOneAlert() throws Exception {
        AlertCooldownService cooldown = new AlertCooldownService(template, Duration.ofMinutes(5), Clock.systemUTC());
        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        try {
            for (int i = 0; i < threads; i++) {
                Callable<Boolean> task = () -> {
                    start.await();
                    return cooldown.tryAcquire("DEV-1", "TEMPERATURE", "CRITICAL");
                };
                results.add(pool.submit(task));
            }
            start.countDown();
            long fired = 0;
            for (Future<Boolean> result : results) {
                if (result.get()) {
                    fired++;
                }
            }
            assertThat(fired).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void claimExpiresAfterTheWindowAndCriticalBlocksWarning() throws Exception {
        AlertCooldownService cooldown = new AlertCooldownService(template, Duration.ofMillis(800), Clock.systemUTC());

        assertThat(cooldown.tryAcquire("DEV-2", "CO2", "CRITICAL")).isTrue();
        assertThat(cooldown.tryAcquire("DEV-2", "CO2", "WARNING")).isFalse();
        Long ttl = template.getExpire(AlertCooldownService.key("DEV-2", "CO2", "CRITICAL"));
        assertThat(ttl).isNotNull().isGreaterThanOrEqualTo(0);

        Thread.sleep(1200);

        assertThat(cooldown.tryAcquire("DEV-2", "CO2", "WARNING")).isTrue();
        assertThat(cooldown.tryAcquire("DEV-2", "CO2", "CRITICAL")).isTrue();
    }

    @Test
    void releaseLetsTheNextBreachAlertImmediately() {
        AlertCooldownService cooldown = new AlertCooldownService(template, Duration.ofMinutes(5), Clock.systemUTC());

        assertThat(cooldown.tryAcquire("DEV-3", "HUMIDITY", "WARNING")).isTrue();
        cooldown.release("DEV-3", "HUMIDITY", "WARNING");
        assertThat(cooldown.tryAcquire("DEV-3", "HUMIDITY", "WARNING")).isTrue();
    }
}
