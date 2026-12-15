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

import java.util.ArrayList;
import java.util.List;

/**
 * DynamoDB access for table {@code iot-sensor-events}.
 *
 * <p>Key design: partition key = deviceId, sort key = timestamp (ISO-8601 string, so string order
 * = time order). All reads for one device are a single Query on one partition - no table scans.
 */
@Repository
@RequiredArgsConstructor
@Slf4j
public class SensorEventRepository {

    private static final String TABLE_NAME = "iot-sensor-events";
    private static final int MAX_HISTORY_ITEMS = 100;

    private final DynamoDbEnhancedClient dynamoDbEnhancedClient;

    private DynamoDbTable<SensorEvent> getTable() {
        return dynamoDbEnhancedClient.table(TABLE_NAME, TableSchema.fromBean(SensorEvent.class));
    }

    /**
     * PutItem = insert or overwrite. Writing the same deviceId + timestamp twice leaves one row,
     * so a repeated save of the same event is harmless.
     */
    public void save(SensorEvent event) {
        log.info("Saving sensor event: deviceId={}, timestamp={}", event.getDeviceId(), event.getTimestamp());
        getTable().putItem(event);
    }

    /** Newest first, at most {@value #MAX_HISTORY_ITEMS} items. */
    public List<SensorEvent> findByDeviceId(String deviceId) {
        QueryConditional sameDevice = QueryConditional
                .keyEqualTo(Key.builder().partitionValue(deviceId).build());
        QueryEnhancedRequest request = QueryEnhancedRequest.builder()
                .queryConditional(sameDevice)
                .scanIndexForward(false) // sort key descending = latest first
                .limit(MAX_HISTORY_ITEMS) // this is the page size, not a total limit
                .build();

        // The SDK pages automatically while we iterate, so stop ourselves after 100 items.
        List<SensorEvent> result = new ArrayList<>();
        for (SensorEvent event : getTable().query(request).items()) {
            if (result.size() >= MAX_HISTORY_ITEMS) {
                break;
            }
            result.add(event);
        }
        return result;
    }

    public List<SensorEvent> findByDeviceIdAndTimeRange(String deviceId, String fromTs, String toTs) {
        QueryConditional betweenTimes = QueryConditional.sortBetween(
                Key.builder().partitionValue(deviceId).sortValue(fromTs).build(),
                Key.builder().partitionValue(deviceId).sortValue(toTs).build()
        );
        List<SensorEvent> result = new ArrayList<>();
        for (SensorEvent event : getTable().query(betweenTimes).items()) {
            result.add(event);
        }
        return result;
    }

    public SensorEvent findLatest(String deviceId) {
        List<SensorEvent> events = findByDeviceId(deviceId);
        if (events.isEmpty()) {
            return null;
        }
        return events.get(0);
    }
}
