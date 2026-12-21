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
        final String bootstrapServers = System.getenv()
                .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS);
        final String inputTopic = System.getenv()
                .getOrDefault("KAFKA_INPUT_TOPIC", DEFAULT_INPUT_TOPIC);
        final String outputTopic = System.getenv()
                .getOrDefault("KAFKA_OUTPUT_TOPIC", DEFAULT_OUTPUT_TOPIC);
        final String groupId = System.getenv()
                .getOrDefault("KAFKA_GROUP_ID", DEFAULT_GROUP_ID);

        final StreamExecutionEnvironment env = createDefaultEnvironment();
        configurePipeline(env, bootstrapServers, inputTopic, outputTopic, groupId);
        env.execute("flink-iot-sensor-processing");
    }

    static StreamExecutionEnvironment createDefaultEnvironment() {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000);
        return env;
    }

    static void configurePipeline(
            final StreamExecutionEnvironment env,
            final String bootstrapServers,
            final String inputTopic,
            final String outputTopic,
            final String groupId
    ) {
        System.out.println("Using Kafka bootstrap servers: " + bootstrapServers);


        final KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        final KafkaSink<ProcessedSensorEvent> sink = KafkaSink.<ProcessedSensorEvent>builder()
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

        final DataStream<String> rawEvents = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "kafka-sensor-source"
        );

        final DataStream<SensorEvent> parsedEvents = rawEvents
                .flatMap(new SensorEventParser())
                .name("parse-and-validate-events");

        final DataStream<ProcessedSensorEvent> processedEvents = parsedEvents
                .keyBy(SensorEvent::sensorId)
                .process(new SensorEventAggregator())
                .name("stateful-sensor-aggregation");

        processedEvents.sinkTo(sink).name("kafka-sensor-sink");
    }
}
