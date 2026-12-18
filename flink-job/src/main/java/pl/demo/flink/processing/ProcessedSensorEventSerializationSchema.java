package pl.demo.flink.processing;

import org.apache.flink.api.common.serialization.SerializationSchema;
import pl.demo.flink.model.ProcessedSensorEvent;import pl.demo.flink.utils.JsonSerde;

public class ProcessedSensorEventSerializationSchema implements SerializationSchema<ProcessedSensorEvent> {
    @Override
    public byte[] serialize(ProcessedSensorEvent event) {
        return JsonSerde.toBytes(event);
    }
}
