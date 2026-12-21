package pl.demo.flink;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers(disabledWithoutDocker = true)
class SensorPipelineIntegrationTest {
    private static final DockerImageName KAFKA_IMAGE = DockerImageName.parse("confluentinc/cp-kafka:7.6.1");

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer(KAFKA_IMAGE);

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void shouldProcessKafkaInputAndValidateMovingAverageForTwoSensors() throws Exception {
        final String inputTopic = "sensor-data-it-" + UUID.randomUUID();
        final String outputTopic = "sensor-processed-it-" + UUID.randomUUID();
        final String appGroup = "flink-it-" + UUID.randomUUID();
        final String bootstrapServers = KAFKA.getBootstrapServers();
        final List<InputEvent> inputEvents = loadInputEvents();
        final List<ExpectedOutputEvent> expectedEvents = loadExpectedOutputEvents();

        createTopics(bootstrapServers, inputTopic, outputTopic);

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        env.setParallelism(1);
        SensorStreamJob.configurePipeline(env, bootstrapServers, inputTopic, outputTopic, appGroup);
        final JobClient jobClient = env.executeAsync("flink-it-pipeline");

        try {
            sendInputEvents(bootstrapServers, inputTopic, inputEvents);
            final Map<String, JsonNode> outputBySensorAndTimestamp = waitForOutput(
                    bootstrapServers,
                    outputTopic,
                    expectedEvents.size()
            );

            assertEquals(expectedEvents.size(), outputBySensorAndTimestamp.size());
            for (ExpectedOutputEvent expected : expectedEvents) {
                final String key = compositeKey(expected.sensorId(), expected.timestamp());
                final JsonNode actual = outputBySensorAndTimestamp.get(key);

                assertNotNull(actual, "Missing output for " + key);
                assertEquals(expected.sensorId(), actual.get("sensor_id").asText());
                assertEquals(expected.timestamp(), actual.get("timestamp").asText());
                assertEquals(expected.averageTemperature(), actual.get("average_temperature").asDouble(), 0.0001);
                assertEquals(expected.anomaly(), actual.get("anomaly").asBoolean());
                assertEquals(expected.anomalyDescription(), actual.get("anomaly_description").asText());
            }
        } finally {
            jobClient.cancel().get();
        }
    }

    private static void createTopics(String bootstrapServers, String inputTopic, String outputTopic) throws Exception {
        final Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        try (AdminClient admin = AdminClient.create(props)) {
            admin.createTopics(List.of(
                    new NewTopic(inputTopic, 1, (short) 1),
                    new NewTopic(outputTopic, 1, (short) 1)
            )).all().get();
        }
    }

    private static void sendInputEvents(
            String bootstrapServers,
            String inputTopic,
            List<InputEvent> events
    ) throws Exception {
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (InputEvent event : events) {
                producer.send(new ProducerRecord<>(
                        inputTopic,
                        event.sensorId(),
                        MAPPER.writeValueAsString(event)
                )).get();
            }
        }
    }

    private static Map<String, JsonNode> waitForOutput(
            String bootstrapServers,
            String outputTopic,
            int expectedMessages
    ) throws Exception {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "verification-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(outputTopic));
            final List<ConsumerRecord<String, String>> outputRecords = new ArrayList<>();
            final long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (System.nanoTime() < deadline && outputRecords.size() < expectedMessages) {
                final ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                records.forEach(outputRecords::add);
            }

            if (outputRecords.size() >= expectedMessages) {
                final Map<String, JsonNode> outputByKey = new HashMap<>();
                for (ConsumerRecord<String, String> record : outputRecords) {
                    final JsonNode payload = MAPPER.readTree(record.value());
                    final String key = compositeKey(
                            payload.get("sensor_id").asText(),
                            payload.get("timestamp").asText()
                    );
                    outputByKey.put(key, payload);
                }
                return outputByKey;
            }
        }

        throw new AssertionError("Expected " + expectedMessages + " processed records within timeout");
    }

    private static List<InputEvent> loadInputEvents() throws Exception {
        try (InputStream stream = SensorPipelineIntegrationTest.class
                .getResourceAsStream("/integration/sensor-pipeline-input.json")) {
            assertNotNull(stream, "Missing resource: integration/sensor-pipeline-input.json");
            return List.of(MAPPER.readValue(stream, InputEvent[].class));
        }
    }

    private static List<ExpectedOutputEvent> loadExpectedOutputEvents() throws Exception {
        try (InputStream stream = SensorPipelineIntegrationTest.class
                .getResourceAsStream("/integration/sensor-pipeline-output.json")) {
            assertNotNull(stream, "Missing resource: integration/sensor-pipeline-output.json");
            return List.of(MAPPER.readValue(stream, ExpectedOutputEvent[].class));
        }
    }

    private static String compositeKey(String sensorId, String timestamp) {
        return sensorId + "|" + timestamp;
    }

    private record InputEvent(
            @JsonProperty("sensor_id") String sensorId,
            @JsonProperty("building_id") String buildingId,
            @JsonProperty("room_id") String roomId,
            String timestamp,
            double temperature,
            double humidity,
            double pressure
    ) {}

    private record ExpectedOutputEvent(
            @JsonProperty("sensor_id") String sensorId,
            String timestamp,
            @JsonProperty("average_temperature") double averageTemperature,
            boolean anomaly,
            @JsonProperty("anomaly_description") String anomalyDescription
    ) {}
}
