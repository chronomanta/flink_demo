# Flink Job (Java + Maven)

First Apache Flink demo job (DataStream API) for the pipeline:

`sensor-data (Kafka) -> Flink -> sensor-processed (Kafka)`

## What the Job Does

- reads JSON from Kafka topic `sensor-data` via `KafkaSource`,
- parses and validates records (`SensorEvent`),
- skips invalid records and logs warnings,
- groups data by `sensor_id` (`keyBy`),
- performs stateful per-sensor processing (`ValueState`):
  - measurement count,
  - temperature sum,
  - average temperature,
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
- Parallelism: `2`

## Build JAR

```bash
cd flink-job
mvn clean package
```

Output JAR (fat JAR):

- `target/flink-job-0.1.0-SNAPSHOT.jar`

## Run on a Live Flink Cluster

Using Flink CLI (on the JobManager host):

```bash
flink run -m 192.168.0.100:8081 /path/to/flink-job/target/flink-job-0.1.0-SNAPSHOT.jar
```

Optionally override arguments:

```bash
flink run -m 192.168.0.100:8081 /path/to/flink-job/target/flink-job-0.1.0-SNAPSHOT.jar 192.168.0.100:9092 sensor-data sensor-processed
```

Alternative: upload the JAR via Flink Web UI (`http://192.168.0.100:8081`) and start the job there.
