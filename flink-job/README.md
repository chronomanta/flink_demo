# Flink Job (Java + Maven)

Pierwszy job demonstracyjny Apache Flink (DataStream API) dla przepływu:

`sensor-data (Kafka) -> Flink -> sensor-processed (Kafka)`

## Co robi job

- czyta JSON z Kafka topic `sensor-data` przez `KafkaSource`,
- parsuje i waliduje rekordy (`SensorEvent`),
- pomija błędne rekordy i loguje ostrzeżenia,
- grupuje dane po `sensor_id` (`keyBy`),
- przetwarza stanowo per czujnik (`ValueState`):
  - liczba pomiarów,
  - suma temperatur,
  - średnia temperatura,
  - detekcja anomalii (`temperature > 30°C`),
- zapisuje wynik JSON do topic `sensor-processed` przez `KafkaSink` (AT_LEAST_ONCE),
- używa `sensor_id` jako klucza rekordu wyjściowego Kafka.

## Domyślna konfiguracja

- Kafka broker: `192.168.0.100:9092`
- Input topic: `sensor-data`
- Output topic: `sensor-processed`
- Consumer group id: `flink-iot-demo`
- Przy pierwszym starcie: od najstarszego offsetu (`earliest`)
- Przy kolejnych startach: od ostatniego offsetu zatwierdzonego przez checkpoint
- Checkpointy: co 10 sekund; Flink commituje offsety Kafka po zakończonym checkpointcie
- Parallelism: `2`

## Budowanie JAR

```bash
cd flink-job
mvn clean package
```

Wynikowy JAR (fat JAR) znajduje się w:

- `target/flink-job-0.1.0-SNAPSHOT.jar`

## Uruchomienie na działającym klastrze Flink

Przez Flink CLI (na hoście z JobManagerem):

```bash
flink run -m 192.168.0.100:8081 /ścieżka/do/flink-job/target/flink-job-0.1.0-SNAPSHOT.jar
```

Opcjonalnie możesz nadpisać parametry przez argumenty:

```bash
flink run -m 192.168.0.100:8081 /ścieżka/do/flink-job/target/flink-job-0.1.0-SNAPSHOT.jar 192.168.0.100:9092 sensor-data sensor-processed
```

Alternatywnie: wgraj JAR przez Flink Web UI (`http://192.168.0.100:8081`) i uruchom job z interfejsu.
