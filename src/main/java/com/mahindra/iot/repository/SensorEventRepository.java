package com.mahindra.iot.repository;

import com.mahindra.iot.model.SensorEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Repository;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.TableSchema;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryConditional;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryEnhancedRequest;

import java.util.List;
import java.util.stream.Collectors;

@Repository
@RequiredArgsConstructor
@Slf4j
public class SensorEventRepository {

    private final DynamoDbEnhancedClient dynamoDbEnhancedClient;
    private static final String TABLE_NAME = "iot-sensor-events";

    private DynamoDbTable<SensorEvent> getTable() {
        return dynamoDbEnhancedClient.table(TABLE_NAME, TableSchema.fromBean(SensorEvent.class));
    }

    public void save(SensorEvent event) {
        log.info("Saving sensor event: deviceId={}, timestamp={}", event.getDeviceId(), event.getTimestamp());
        getTable().putItem(event);
    }

    public List<SensorEvent> findByDeviceId(String deviceId) {
        QueryConditional queryConditional = QueryConditional
                .keyEqualTo(Key.builder().partitionValue(deviceId).build());
        return getTable().query(QueryEnhancedRequest.builder()
                        .queryConditional(queryConditional)
                        .scanIndexForward(false) // latest first
                        .limit(100)
                        .build())
                .items()
                .stream()
                .collect(Collectors.toList());
    }

    public List<SensorEvent> findByDeviceIdAndTimeRange(String deviceId, String fromTs, String toTs) {
        QueryConditional queryConditional = QueryConditional.sortBetween(
                Key.builder().partitionValue(deviceId).sortValue(fromTs).build(),
                Key.builder().partitionValue(deviceId).sortValue(toTs).build()
        );
        return getTable().query(queryConditional).items().stream().collect(Collectors.toList());
    }

    public SensorEvent findLatest(String deviceId) {
        return findByDeviceId(deviceId).stream().findFirst().orElse(null);
    }
}
