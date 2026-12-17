package pl.demo.flink.processing;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SerializationSchema;
import pl.demo.flink.model.ProcessedSensorEvent;

public class ProcessedSensorEventSerializationSchema implements SerializationSchema<ProcessedSensorEvent> {
    private transient ObjectMapper objectMapper;

    @Override
    public byte[] serialize(ProcessedSensorEvent event) {
        try {
            return getObjectMapper().writeValueAsBytes(event);
        } catch (Exception ex) {
            throw new RuntimeException("Unable to serialize ProcessedSensorEvent to JSON", ex);
        }
    }

    private ObjectMapper getObjectMapper() {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper;
    }
}
