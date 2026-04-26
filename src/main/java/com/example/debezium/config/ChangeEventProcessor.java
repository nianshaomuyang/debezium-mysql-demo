package com.example.debezium.config;

import com.example.debezium.model.ChangeEvent;
import com.example.debezium.service.ChangeEventHandler;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class ChangeEventProcessor {

    private final ObjectMapper objectMapper;
    private final ChangeEventHandler changeEventHandler;

    public void process(String record) throws IOException {
        log.debug("Received record: {}", record);

        JsonNode jsonNode = objectMapper.readTree(record);
        JsonNode payload = jsonNode.path("payload");

        if (payload.isMissingNode() || payload.isNull()) {
            log.warn("Received record with null payload, skipping");
            return;
        }

        String operation = payload.path("op").asText();
        if (operation == null || operation.isEmpty()) {
            log.debug("Received record without operation, likely a schema change, skipping");
            return;
        }

        JsonNode source = payload.path("source");
        String database = source.path("db").asText();
        String table = source.path("table").asText();
        Long timestamp = payload.path("ts_ms").asLong();

        JsonNode beforeNode = payload.path("before");
        JsonNode afterNode = payload.path("after");

        ChangeEvent event = ChangeEvent.builder()
                .id(UUID.randomUUID().toString())
                .source(source.path("name").asText())
                .database(database)
                .table(table)
                .operation(ChangeEvent.Operation.fromCode(operation))
                .timestamp(timestamp)
                .before(convertToMap(beforeNode))
                .after(convertToMap(afterNode))
                .build();

        changeEventHandler.handleEvent(event);
    }

    private Map<String, Object> convertToMap(JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }

        Map<String, Object> map = new HashMap<>();
        node.fields().forEachRemaining(entry -> {
            String key = entry.getKey();
            JsonNode value = entry.getValue();

            if (value.isNull()) {
                map.put(key, null);
            } else if (value.isTextual()) {
                map.put(key, value.asText());
            } else if (value.isInt()) {
                map.put(key, value.asInt());
            } else if (value.isLong()) {
                map.put(key, value.asLong());
            } else if (value.isDouble()) {
                map.put(key, value.asDouble());
            } else if (value.isBoolean()) {
                map.put(key, value.asBoolean());
            } else {
                map.put(key, value.toString());
            }
        });

        return map;
    }
}
