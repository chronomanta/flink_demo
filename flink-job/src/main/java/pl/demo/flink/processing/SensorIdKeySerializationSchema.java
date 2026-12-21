package pl.demo.flink.processing;

import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.serialization.SerializationSchema;
import pl.demo.flink.model.ProcessedSensorEvent;

public class SensorIdKeySerializationSchema implements SerializationSchema<ProcessedSensorEvent> {
    @Override
    public byte[] serialize(ProcessedSensorEvent event) {
        return event.sensorId().getBytes(StandardCharsets.UTF_8);
    }
}
