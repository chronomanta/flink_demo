package pl.demo.flink.processing;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import lombok.extern.slf4j.Slf4j;
import pl.demo.flink.model.SensorEvent;import pl.demo.flink.utils.JsonSerde;

@Slf4j
public class SensorEventParser implements FlatMapFunction<String, SensorEvent> {

    @Override
    public void flatMap(final String rawJson, final Collector<SensorEvent> out) {
        try {
            final SensorEvent event = JsonSerde.fromString(rawJson, SensorEvent.class);
            if (isValid(event)) {
                out.collect(event);
            } else {
                log.warn("Skipping invalid event: {}", rawJson);
            }
        } catch (Exception ex) {
            log.warn("Skipping malformed JSON: {}", rawJson, ex);
        }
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
