package com.orderpayment.events;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Shared JSON serializer/deserializer for Kafka Saga commands and events.
 */
public final class EventJsonCodec {

    private final JsonMapper jsonMapper;

    public EventJsonCodec() {
        this(JsonMapper.builder().build());
    }

    public EventJsonCodec(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    public String toJson(Object event) {
        try {
            return jsonMapper.writeValueAsString(event);
        } catch (JacksonException ex) {
            throw new IllegalStateException("Failed to serialize event: " + event, ex);
        }
    }

    public <T> T fromJson(String payload, Class<T> targetType) {
        try {
            return jsonMapper.readValue(payload, targetType);
        } catch (JacksonException ex) {
            throw new IllegalArgumentException("Failed to deserialize payload as " + targetType.getSimpleName(), ex);
        }
    }
}
