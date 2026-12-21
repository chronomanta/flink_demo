package pl.demo.flink.processing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;
import pl.demo.flink.model.SensorEvent;

class SensorEventParserTest {
    private final SensorEventParser parser = new SensorEventParser();

    @Test
    void emitsValidJsonEvent() {
        List<SensorEvent> output = new ArrayList<>();

        parser.flatMap(validJson(), new ListCollector<>(output));

        assertEquals(1, output.size());
        assertEquals("sensor-001", output.get(0).sensorId());
        assertEquals(25.5, output.get(0).temperature());
    }

    @Test
    void skipsMalformedJsonAndInvalidValues() {
        List<SensorEvent> output = new ArrayList<>();
        ListCollector<SensorEvent> collector = new ListCollector<>(output);

        parser.flatMap("{not-json", collector);
        parser.flatMap(validJson().replace("\"temperature\":25.5", "\"temperature\":81"), collector);

        assertTrue(output.isEmpty());
    }

    private String validJson() {
        return """
                {"sensor_id":"sensor-001","building_id":"building-01","room_id":"room-01",
                 "timestamp":"2026-12-21T12:00:00Z","temperature":25.5,"humidity":48.0,
                 "pressure":1015.0}
                """;
    }

    private record ListCollector<T>(List<T> output) implements Collector<T> {
        @Override
        public void collect(T record) {
            output.add(record);
        }

        @Override
        public void close() {
        }
    }
}
