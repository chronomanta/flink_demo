package pl.demo.flink.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import pl.demo.flink.model.SensorEvent;

class JsonSerdeTest {
    @Test
    void serializesAndDeserializesSensorEvent() throws Exception {
        SensorEvent event = new SensorEvent(
                "sensor-001", "building-01", "room-01", "2026-12-21T12:00:00Z",
                25.5, 48.0, 1015.0
        );

        String json = new String(JsonSerde.toBytes(event), java.nio.charset.StandardCharsets.UTF_8);
        SensorEvent restored = JsonSerde.fromString(json, SensorEvent.class);

        assertEquals(event, restored);
        JsonNode payload = new ObjectMapper().readTree(json);
        assertEquals("sensor-001", payload.get("sensor_id").asText());
        assertFalse(payload.has("nonexistent_field"));
    }

    @Test
    void ignoresUnknownProperties() {
        String json = """
                {"sensor_id":"sensor-002","building_id":"building-02","room_id":"room-02",
                 "timestamp":"2026-12-21T12:00:00Z","temperature":21.0,"humidity":42.0,
                 "pressure":1010.0,"unknown":true}
                """;

        SensorEvent event = JsonSerde.fromString(json, SensorEvent.class);

        assertEquals("sensor-002", event.sensorId());
    }
}
