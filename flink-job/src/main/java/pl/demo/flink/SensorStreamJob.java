package pl.demo.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import pl.demo.flink.model.ProcessedSensorEvent;
import pl.demo.flink.model.SensorEvent;
import pl.demo.flink.processing.ProcessedSensorEventSerializationSchema;
import pl.demo.flink.processing.SensorEventAggregator;
import pl.demo.flink.processing.SensorEventParser;
import pl.demo.flink.processing.SensorIdKeySerializationSchema;

public class SensorStreamJob {
    private static final String DEFAULT_BOOTSTRAP_SERVERS = "192.168.0.100:9092";
    private static final String DEFAULT_INPUT_TOPIC = "sensor-data";
    private static final String DEFAULT_OUTPUT_TOPIC = "sensor-processed";
    private static final String DEFAULT_GROUP_ID = "flink-iot-demo";

    public static void main(String[] args) throws Exception {
        String bootstrapServers = args.length > 0 ? args[0] : DEFAULT_BOOTSTRAP_SERVERS;
        String inputTopic = args.length > 1 ? args[1] : DEFAULT_INPUT_TOPIC;
        String outputTopic = args.length > 2 ? args[2] : DEFAULT_OUTPUT_TOPIC;

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId(DEFAULT_GROUP_ID)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        KafkaSink<ProcessedSensorEvent> sink = KafkaSink.<ProcessedSensorEvent>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<ProcessedSensorEvent>builder()
                                .setTopic(outputTopic)
                                .setKeySerializationSchema(new SensorIdKeySerializationSchema())
                                .setValueSerializationSchema(new ProcessedSensorEventSerializationSchema())
                                .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        DataStream<String> rawEvents = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "kafka-sensor-source"
        );

        DataStream<SensorEvent> parsedEvents = rawEvents
                .flatMap(new SensorEventParser())
                .name("parse-and-validate-events");

        DataStream<ProcessedSensorEvent> processedEvents = parsedEvents
                .keyBy(SensorEvent::sensorId)
                .process(new SensorEventAggregator())
                .name("stateful-sensor-aggregation");

        processedEvents.sinkTo(sink).name("kafka-sensor-sink");

        env.execute("flink-iot-sensor-processing");
    }
}
