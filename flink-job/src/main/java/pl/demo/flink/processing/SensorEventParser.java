package pl.demo.flink.processing;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.demo.flink.model.SensorEvent;

public class SensorEventParser implements FlatMapFunction<String, SensorEvent> {
    private static final Logger LOG = LoggerFactory.getLogger(SensorEventParser.class);
    private transient ObjectMapper objectMapper;

    @Override
    public void flatMap(String rawJson, Collector<SensorEvent> out) {
        try {
            SensorEvent event = getObjectMapper().readValue(rawJson, SensorEvent.class);
            if (isValid(event)) {
                out.collect(event);
            } else {
                LOG.warn("Skipping invalid event: {}", rawJson);
            }
        } catch (Exception ex) {
            LOG.warn("Skipping malformed JSON: {}", rawJson, ex);
        }
    }

    private ObjectMapper getObjectMapper() {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper()
                    .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        }
        return objectMapper;
    }

    private boolean isValid(SensorEvent event) {
        if (event == null) {
            return false;
        }
        if (isBlank(event.sensorId()) || isBlank(event.buildingId()) || isBlank(event.roomId()) || isBlank(event.timestamp())) {
            return false;
        }
        if (event.temperature() < -50.0 || event.temperature() > 80.0) {
            return false;
        }
        if (event.humidity() < 0.0 || event.humidity() > 100.0) {
            return false;
        }
        return event.pressure() >= 300.0 && event.pressure() <= 1200.0;
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
