package pl.demo.flink.processing;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import pl.demo.flink.model.ProcessedSensorEvent;
import pl.demo.flink.model.SensorEvent;

public class SensorEventAggregator extends KeyedProcessFunction<String, SensorEvent, ProcessedSensorEvent> {
    private static final int SMA_WINDOW_SIZE = 20;

    private transient ListState<Double> recentTemperaturesState;
    private transient ValueState<Double> windowTemperatureSumState;

    @Override
    public void open(OpenContext openContext) {
        recentTemperaturesState = getRuntimeContext().getListState(
                new ListStateDescriptor<>("recent-temperatures", Double.class)
        );
        windowTemperatureSumState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("temperature-window-sum", Double.class)
        );
    }

    @Override
    public void processElement(
            final SensorEvent event,
            final KeyedProcessFunction<String, SensorEvent, ProcessedSensorEvent>.Context context,
            final Collector<ProcessedSensorEvent> out
    ) throws Exception {
        final Deque<Double> window = new ArrayDeque<>();
        for (Double temperature : recentTemperaturesState.get()) {
            if (temperature != null) {
                window.addLast(temperature);
            }
        }

        double windowSum = windowTemperatureSumState.value() == null ? 0.0 : windowTemperatureSumState.value();
        final double currentTemperature = event.temperature();

        window.addLast(currentTemperature);
        windowSum += currentTemperature;

        if (window.size() > SMA_WINDOW_SIZE) {
            windowSum -= window.removeFirst();
        }

        recentTemperaturesState.update(new ArrayList<>(window));
        windowTemperatureSumState.update(windowSum);

        final double averageTemperature = windowSum / window.size();
        final boolean anomaly = event.temperature() > 30.0;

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
