package pl.demo.flink.processing;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import pl.demo.flink.model.ProcessedSensorEvent;
import pl.demo.flink.utils.JsonSerde;

class SerializationSchemaTest {
    private final ProcessedSensorEvent event = new ProcessedSensorEvent(
            "sensor-001", "building-01", "room-01", "2026-12-21T12:00:00Z",
            31.0, 48.0, 1015.0, 27.5, true, "Temperature above 30C"
    );

    @Test
    void sensorIdIsTheKafkaKey() {
        assertArrayEquals(
                "sensor-001".getBytes(StandardCharsets.UTF_8),
                new SensorIdKeySerializationSchema().serialize(event)
        );
    }

    @Test
    void processedEventIsSerializedAsJson() {
        byte[] bytes = new ProcessedSensorEventSerializationSchema().serialize(event);
        ProcessedSensorEvent restored = JsonSerde.fromString(
                new String(bytes, StandardCharsets.UTF_8),
                ProcessedSensorEvent.class
        );

        assertEquals(event, restored);
        assertTrue(new String(bytes, StandardCharsets.UTF_8).contains("\"average_temperature\":27.5"));
    }
}
