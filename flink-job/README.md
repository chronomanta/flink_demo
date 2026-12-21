# Flink Job (Java + Maven)

First Apache Flink demo job (DataStream API) for the pipeline:

`sensor-data (Kafka) -> Flink -> sensor-processed (Kafka)`

## What the Job Does

- reads JSON from Kafka topic `sensor-data` via `KafkaSource`,
- parses and validates records (`SensorEvent`),
- skips invalid records and logs warnings,
- groups data by `sensor_id` (`keyBy`),
- performs stateful per-sensor processing:
  - keeps the latest 20 temperatures for each sensor (`ListState`),
  - tracks the rolling temperature sum (`ValueState`),
  - calculates the current rolling average temperature,
  - anomaly detection (`temperature > 30°C`),
- writes JSON output to topic `sensor-processed` through `KafkaSink` (AT_LEAST_ONCE),
- uses `sensor_id` as the output Kafka record key.

## Default Configuration

- Kafka broker: `192.168.0.100:9092`
- Input topic: `sensor-data`
- Output topic: `sensor-processed`
- Consumer group id: `flink-iot-demo`
- First start: from oldest offset (`earliest`)
- Next starts: from latest checkpoint-committed offset
- Checkpoints: every 10 seconds; Flink commits Kafka offsets on completed checkpoints
- Default JobManager parallelism: `2`; the value can be changed when submitting a job

## Build JAR

```bash
cd flink-job
mvn clean package
```

Output JAR (fat JAR):

- `target/flink-job-0.1.0-SNAPSHOT.jar`

## Tests

```bash
cd flink-job
mvn test
```

`mvn test` runs unit tests and also an end-to-end integration test (`SensorPipelineIntegrationTest`) with Testcontainers Kafka + local Flink runtime.
If Docker is not available, this integration test is automatically skipped.
The integration test uses fixtures from `src/test/resources/integration/`:
- `sensor-pipeline-input.json` (60 input records: 30 for each of 2 sensors),
- `sensor-pipeline-output.json` (expected rolling-average outputs).

## Run on a Live Flink Cluster

Using Flink CLI (on the JobManager host):

```bash
flink run -m 192.168.0.100:8081 /path/to/flink-job/target/flink-job-0.1.0-SNAPSHOT.jar
```

The job does not read positional command-line arguments. Override configuration with environment variables:

```bash
export KAFKA_BOOTSTRAP_SERVERS=192.168.0.100:9092
export KAFKA_INPUT_TOPIC=sensor-data
export KAFKA_OUTPUT_TOPIC=sensor-processed
flink run -m 192.168.0.100:8081 /path/to/flink-job/target/flink-job-0.1.0-SNAPSHOT.jar
```

Alternative: upload the JAR via Flink Web UI (`http://192.168.0.100:8081`) and start the job there.
