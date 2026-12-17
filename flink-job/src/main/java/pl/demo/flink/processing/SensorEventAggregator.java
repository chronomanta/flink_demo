package pl.demo.flink.processing;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import pl.demo.flink.model.ProcessedSensorEvent;
import pl.demo.flink.model.SensorEvent;

public class SensorEventAggregator extends KeyedProcessFunction<String, SensorEvent, ProcessedSensorEvent> {
    private transient ValueState<Long> measurementCountState;
    private transient ValueState<Double> temperatureSumState;

    @Override
    public void open(OpenContext openContext) {
        measurementCountState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("measurement-count", Long.class)
        );
        temperatureSumState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("temperature-sum", Double.class)
        );
    }

    @Override
    public void processElement(
            SensorEvent event,
            KeyedProcessFunction<String, SensorEvent, ProcessedSensorEvent>.Context context,
            Collector<ProcessedSensorEvent> out
    ) throws Exception {
        Long count = measurementCountState.value();
        Double sum = temperatureSumState.value();
        long updatedCount = (count == null ? 0L : count) + 1L;
        double updatedSum = (sum == null ? 0.0 : sum) + event.temperature();

        measurementCountState.update(updatedCount);
        temperatureSumState.update(updatedSum);

        double averageTemperature = updatedSum / updatedCount;
        boolean anomaly = event.temperature() > 30.0;

        out.collect(new ProcessedSensorEvent(
                event.sensorId(),
                event.buildingId(),
                event.roomId(),
                event.timestamp(),
                event.temperature(),
                event.humidity(),
                event.pressure(),
                averageTemperature,
                anomaly,
                anomaly ? "Temperature above 30C" : ""
        ));
    }
}
