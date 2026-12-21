# Apache Flink in Practice – Stream Processing and Scalability Analysis

## 1. Introduction to Parallel and Distributed Processing

### 1.1. Why Sequential Processing Is Not Always Enough

In the traditional sequential approach, data is processed step by step in a single execution stream. This approach may be sufficient for small volumes, but it quickly becomes a limitation in the context of **big data**, where the number of records, the data ingestion rate, and the computation cost per record all grow.

**Parallel processing** means executing multiple parts of the same task simultaneously. The simplest case involves **embarrassingly parallel** problems—tasks in which data can be divided into independent fragments and processed without costly synchronization between threads or processes.

**Distributed processing** means running computations across multiple machines (or processes on different hosts) that communicate over a network. Parallelism and distribution are related, but they are not equivalent:

- parallelism describes how many operations happen at the same time;
- distribution describes where these operations happen (on how many nodes);
- a system can be parallel without being distributed (for example, many cores in a single machine);
- a system can be distributed and highly parallel (many machines with many cores).

In practice, systems are scaled in two ways:

- **vertical scaling**: strengthening a single machine (more CPU, RAM, or a faster disk);
- **horizontal scaling**: adding more machines and distributing the workload.

Vertical scaling is operationally simpler, but it has a hard hardware and cost limit. Horizontal scaling offers greater growth potential, but requires solutions for data partitioning, coordination, and fault tolerance.

Parallel and distributed processing can increase throughput and allow a system to scale as the data volume grows. However, they also introduce greater complexity, network communication costs, and more difficult diagnostics.

### 1.2. Stream Processing

**Stream processing** means processing data continuously as it arrives instead of waiting for the complete input set. This model is especially important wherever data is generated continuously: telemetry, logs, measurements, and application events.

Unlike batch processing, where a result is typically produced only after the entire batch has finished, stream processing makes it possible to publish results incrementally. In practice, the two styles can complement one another: the same system can process live data and periodically analyze larger batches.

The following chapters connect this context with a concrete demonstration project and the technologies used.

---

## 2. Apache Flink – Architecture and Capabilities

Apache Flink addresses the problems described in section 1: increasing data volumes, the need for low latency, and the need for horizontal scaling without manually managing every processing stage. It is noteworthy because it combines a streaming model with mature mechanisms for distributed operation: parallel operator execution, application state, checkpointing, and fault recovery.

Flink is a data-processing platform that supports both stream and batch processing. In practice, it is most often used for continuously arriving data, but it can also execute jobs over larger batches.

### 2.1. Basic Architecture: JobManager, TaskManager, Task Slot

In simplified terms:

- the **JobManager** coordinates job execution (scheduling, task assignment, checkpointing, and recovery);
- the **TaskManager** executes the computations;
- a **Task Slot** is a logical portion of a TaskManager's resources made available to subtasks.

At the conceptual level:

- a **Job** is an executable processing graph;
- an **Operator** is a single operation (for example, mapping, filtering, or aggregation);
- a **Task** is the execution of an operator in the execution graph;
- a **Subtask** is a parallel instance of a task.

### 2.2. Parallelism: What It Means and What It Does Not Mean

The `parallelism` parameter defines the number of parallel operator subtasks. It is a key performance lever, but it does not operate independently of the rest of the system.

Increasing parallelism does not necessarily produce linear acceleration because possible constraints include:

- the volume and characteristics of the input data;
- uneven key distribution (data skew);
- communication and serialization costs between operators;
- sink or external-system throughput;
- the number of available slots and CPU/RAM resources.

Therefore, parallelism should be analyzed together with load and backpressure metrics rather than considered only from the perspective of the configuration value.

### 2.3. Operator Chaining and Slot Sharing

**Operator chaining** allows compatible operators to be combined into a single execution chain, usually reducing communication overhead.

**Slot sharing** means that subtasks belonging to different operators can share the resources of a single slot. This distinction is important: high operator parallelism does not automatically mean that every subtask occupies a separate slot exclusively.

### 2.4. DataStream API (Java) – Basic Components

The main components of a pipeline in the DataStream API are:

- **Source** – reads the data;
- **Transformations** – transform the stream;
- **Sink** – writes the result.

The most commonly used operations are:

- `map` – a one-to-one transformation;
- `filter` – discards selected records;
- `keyBy` – logically partitions the stream into key groups;
- Process Functions (for example, `KeyedProcessFunction`) – more advanced logic, often with state and timers.

### 2.5. State and Its Role

In streams, a result often depends on history rather than only on the current record. Flink therefore provides **state**, including:

- `ValueState` – one value per key;
- `ListState` – a list of values per key;
- other state types (for example, maps), depending on the requirements.

State is closely tied to fault tolerance: checkpointing and recovery mechanisms allow computations to resume from the last successfully completed checkpoint.

### 2.6. Processing Time and Event Time

**Processing Time** is the clock time of the machine processing the record.  
**Event Time** is the time of the event itself, usually stored in the data.

This distinction is crucial for streaming tasks because it affects window semantics, handling of late data, and interpretation of results. Work with Event Time uses watermarks, which signal progress in event time.

---

## 3. Demonstration Project – Assumptions and Environment

### 3.1. Project Goal

The project demonstrates real-time processing of IoT sensor data. Apache Kafka stores the input data and processing results. Apache Flink reads the records, validates them, and aggregates them by sensor identifier. Prometheus and Grafana are also used to present metrics and visualize system load.

The demonstration project's source code, environment configuration, and startup instructions are available in the [chronomanta/flink_demo](https://github.com/chronomanta/flink_demo) repository.

The experiment aims to observe:

- parallel execution of operators;
- placement of subtasks across TaskManagers;
- throughput changes;
- CPU and memory usage;
- backpressure.

### 3.2. Hardware

**Hardware used in the experiment**

| Device | Processor | RAM | Role |
|---|---|---:|---|
| LattePanda Sigma | Intel Core i5-1340P | 32 GB | Kafka, Flink JobManager, generator, monitoring |
| HP t620 #1 | AMD GX-415GA | 12 GB | Flink TaskManager |
| HP t620 #2 | AMD GX-415GA | 12 GB | Flink TaskManager |

**Example IP address configuration.**

| Role | Example Address |
|---|---|
| Kafka, Flink JobManager, and monitoring | `192.168.0.100` |
| TaskManager #1 | `192.168.0.101` |
| TaskManager #2 | `192.168.0.102` |

The `.100/.101/.102` addresses are illustrative. In every installation, replace them with addresses corresponding to the physical hosts and configure them in `.env` files, Prometheus settings, and the generator and job parameters.

### 3.3. Software

**Service deployment.**

| Computer | Containers and Services |
|---|---|
| LattePanda / control node | Kafka, topic initialization, Kafka UI, Flink JobManager, Prometheus, Grafana, Node Exporter |
| HP t620 #1 / worker node #1 | Flink TaskManager, Node Exporter |
| HP t620 #2 / worker node #2 | Flink TaskManager, Node Exporter |

The containers are started independently on their respective machines using separate `docker-compose.yml` files.

The project uses the following core technology versions:

| Technology | Version |
|---|---|
| Java | 17 |
| Apache Flink | 2.3.1 |
| Apache Kafka | 4.4.0 |
| Flink Kafka Connector | 5.1.0-2.3 |

Docker Compose is configured separately for the three hosts.

## 4. Project Architecture and Components

### 4.1. Data Flow

```mermaid
flowchart TD
    A["Python Generator"] -->|"Key: sensor_id<br/>Value: JSON"| B["Kafka Topic: sensor-data"]
    B --> C["Flink KafkaSource<br/>(kafka-sensor-source)"]
    C --> D["SensorEventParser<br/>(parse-and-validate-events)"]
    D --> E["keyBy(sensor_id)"]
    E --> F["SensorEventAggregator<br/>(stateful-sensor-aggregation)"]
    F --> G["KafkaSink<br/>(kafka-sensor-sink)"]
    G --> H["Kafka Topic: sensor-processed"]
    H --> I["Consumers / Results Analysis"]

    classDef kafka fill:#f5a623,stroke:#b87500,color:#222
    classDef flink fill:#e3f2fd,stroke:#1976d2,color:#123
    classDef external fill:#e8f5e9,stroke:#388e3c,color:#123

    class B,H kafka
    class C,D,E,F,G flink
    class A,I external
```

### 4.2. Data Generator

The generator simulates IoT sensor data. It is written in Python and publishes JSON records to the Kafka topic `sensor-data`.

Example sensor reading generated by the application (JSON):

```json
{
  "sensor_id": "sensor-001",
  "building_id": "building-01",
  "room_id": "room-01",
  "timestamp": "2026-12-19T12:49:02Z",
  "temperature": 23.42,
  "humidity": 47.12,
  "pressure": 1012.35
}
```

### 4.3. Apache Kafka

Kafka acts as a buffer and source for stream processing. Both topics, `sensor-data` and `sensor-processed`, are created with 4 partitions and a replication factor of 1.

The four partitions enable parallel reads and writes, with partitioning based on the `sensor_id` key. As a result, records from the same sensor go to the same partition and, logically, to the same state context during key-based processing. The partition count does not impose the same number of subtasks on the remaining pipeline operators.

In a single-node Kafka KRaft configuration, all partitions are stored on one broker, and a replication factor of 1 means that there are no additional copies of the data. This simplifies the demonstration setup, but it does not provide resilience if the broker fails. At a high data volume, disk, CPU, and network interface performance on the Kafka host may also become limiting factors.

### 4.4. Apache Flink

The Flink job's task is to transform raw sensor measurements into data ready for further analysis.

In practice, this involves four steps:

1. receiving measurement events from the `sensor-data` topic;
2. filtering out invalid or incomplete records;
3. calculating derived values for each sensor (including average temperature) and marking simple anomalies;
4. writing the processed records to the `sensor-processed` topic.

The output stream contains measurement data supplemented with average temperature and anomaly indicators. It can be consumed by downstream analytics components, dashboards, or alerting systems.

### 4.5. Monitoring and Observability Components

Kafka UI, Prometheus, Grafana, Node Exporter, and the Flink Web UI serve as the project's **observability layer**. They make the pipeline's behavior, load distribution, and execution metrics easy to inspect.

These components **are not required for the basic data flow** (`generator -> Kafka -> Flink -> Kafka`) to operate. They are nevertheless very useful for instruction and analysis because they enable:

- inspecting topics and records (Kafka UI);
- observing host and process metrics (Prometheus + Node Exporter);
- visualizing trends and comparing experiment variants (Grafana);
- inspecting the execution graph and job status (Flink Web UI).

The procedure for starting these components and verifying their operation in detail is intentionally covered later in this article.

**Project monitoring.**

| Component | Port | Role |
|---|---:|---|
| Flink Prometheus Reporter | 9250 | JobManager and TaskManager metrics |
| Node Exporter | 9100 | CPU, memory, network, and disk metrics |
| Prometheus | 9090 | Metrics collection |
| Grafana | 3000 | Dashboard visualization |
| Kafka UI | 8080 | Diagnostics for topics, partitions, and records |
| Flink Web UI | 8081 | Job execution and visual presentation of the graph and subtasks |

### 4.6. Docker Compose

Docker Compose starts independent sets of services on the control node and two compute nodes:

- `docker/control-node/docker-compose.yml`,
- `docker/worker-node-1/docker-compose.yml`,
- `docker/worker-node-2/docker-compose.yml`.

Each file defines environment variables through a separate `.env` file. The control node uses `CONTROL_NODE_IP`; the TaskManagers use `CONTROL_NODE_IP` and `TASKMANAGER_IP`; and Grafana additionally uses `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD`.

Detailed instructions for starting and verifying the components are provided later in this article.

---

## 5. Implementing Data Processing in Apache Flink

### 5.1. Main Job Class

The `pl.demo.flink.SensorStreamJob` class contains the `main` method and is configured as the main class in the Maven Shade Plugin. The job reads three environment settings:

- `KAFKA_BOOTSTRAP_SERVERS`,
- `KAFKA_INPUT_TOPIC`,
- `KAFKA_OUTPUT_TOPIC`.

The job is configured to:

- perform checkpoints every 10 seconds;
- enforce a minimum interval of 5 seconds between checkpoints;
- start reading from committed offsets, or from the earliest offset if no committed offset is available;
- commit Kafka offsets as part of checkpointing;
- use the `AT_LEAST_ONCE` delivery guarantee at the KafkaSink.

Checkpointing allows the application state and read position to be restored after a failure. It is a recovery mechanism, but it is not equivalent to exactly-once delivery across the entire pipeline. Using `AT_LEAST_ONCE` in the KafkaSink means that records may be written again in certain situations, so the resulting pipeline does not guarantee exactly-once processing.

### 5.2. Data Model

`SensorEvent` represents the input measurement, while `ProcessedSensorEvent` contains the processed data, supplemented with average temperature and an anomaly indicator.

### 5.3. DataStream Pipeline: From Input to Output

Rather than focusing on individual lines of code, it is useful to consider the overall pipeline flow. The pipeline can be described as a sequence of DataStream steps:

1. **Source** – the job reads raw text events from Kafka (`KafkaSource`) from the `sensor-data` topic.
2. **Transformations** – the raw JSON is mapped to a `SensorEvent`, and invalid records are discarded.
3. **`keyBy(sensor_id)`** – the stream is logically partitioned by sensor identifier so that all records with the same sensor identifier are assigned to the same key group and processed using the corresponding keyed state.
4. **Process Function** – state calculations and anomaly detection are performed for each key.
5. **Sink** – the resulting `ProcessedSensorEvent` model is written to the `sensor-processed` topic through `KafkaSink`.

`keyBy` is essential to subsequent processing because it provides a separate state context for each `sensor_id`.

The following is a concise map of classes and responsibilities:

- `flink-job/src/main/java/pl/demo/flink/SensorStreamJob.java` (`pl.demo.flink.SensorStreamJob`) – constructs and starts the entire pipeline;
- `flink-job/src/main/java/pl/demo/flink/processing/SensorEventParser.java` (`pl.demo.flink.processing.SensorEventParser`) – parses JSON and validates records;
- `flink-job/src/main/java/pl/demo/flink/processing/SensorEventAggregator.java` (`pl.demo.flink.processing.SensorEventAggregator`) – implements per-sensor state logic;
- `flink-job/src/main/java/pl/demo/flink/processing/SensorIdKeySerializationSchema.java` – serializes the key of the output record;
- `flink-job/src/main/java/pl/demo/flink/processing/ProcessedSensorEventSerializationSchema.java` – serializes the value of the output record;
- `flink-job/src/main/java/pl/demo/flink/utils/JsonSerde.java` – provides shared JSON serialization and deserialization;
- `flink-job/src/main/java/pl/demo/flink/model/SensorEvent.java` and `flink-job/src/main/java/pl/demo/flink/model/ProcessedSensorEvent.java` – define the input and output models.

### 5.4. `SensorEventAggregator` – Core Processing Logic

`SensorEventAggregator` is the central component of the processing logic. As a `KeyedProcessFunction`, it maintains separate state for each `sensor_id`. It stores the 20 most recent temperature measurements, calculates their Simple Moving Average (SMA), and marks an anomaly when the current temperature exceeds 30°C.

This SMA is calculated separately for each `sensor_id` over a 20-measurement window rather than a time window. If a sensor publishes one measurement per second, the window covers approximately 20 seconds; at one measurement per minute, it covers approximately 20 minutes. The temperature sum is updated incrementally, so calculating the average does not require summing the entire window again.

Each new record updates the state of the corresponding sensor and immediately produces an output record:

```java
window.addLast(currentTemperature);
windowSum += currentTemperature;

if (window.size() > SMA_WINDOW_SIZE) {
    windowSum -= window.removeFirst();
}

recentTemperaturesState.update(new ArrayList<>(window));
windowTemperatureSumState.update(windowSum);

final double averageTemperature = windowSum / window.size();
```

The code does not use Event Time or watermarks. The timestamp stored in a record is event data rather than the basis for automatically switching the job to Event Time semantics.

The example demonstrates per-key state processing (`keyed state`), where the result also depends on earlier events associated with the same sensor.

---

## 6. Test Environment – Verification and Monitoring

The demonstration infrastructure is started using separate Docker Compose configurations on each host. Before startup, the network addresses should be verified. Once started, the management and monitoring interfaces become available:

![Kafka UI after infrastructure startup](assets/kafka_ui.png)

**Kafka UI after infrastructure startup (before starting the Flink job).**  
The list shows the `sensor-data` and `sensor-processed` topics. Both topics have 4 partitions and a replication factor of 1, confirming that the pipeline's input and output layer was created correctly.

![Flink Web UI after cluster startup](assets/flink_ui.png)

**Flink Web UI after cluster startup (before starting the job).**  
The dashboard shows the active cluster resources: 2 TaskManagers and 8 available slots in total. The number of running applications is 0, as expected at the infrastructure startup stage.

![Grafana – Data Processing and Load Distribution sections before job startup](assets/grafana_init_data.png)

**Grafana (part 1): Data Processing and Load Distribution before job startup.**  
The panels in sections A and B show `No data`, which is consistent with the time of the snapshot: the infrastructure is running, but the Flink job and data generator have not yet been started. The slots panel indicates 8 available slots and 0 occupied slots.

![Grafana – Hardware Monitoring section after infrastructure startup](assets/grafana_init_hardware.png)

**Grafana (part 2): Hardware Monitoring after infrastructure startup.**  
The baseline CPU, RAM, network, and disk load is visible before the job starts, providing a reference point for later experiments.

Once the infrastructure is running, upload the Flink job JAR, submit the job, and start the data generator:

![Uploading the JAR file in the Flink Web UI](assets/flink_upload_jar.png)

**Uploading the job JAR in the Flink Web UI.**  
At this stage, the `flink-job.jar` file is added to the Flink Web UI and may be used to start the job.

![Starting the job in the Flink Web UI](assets/flink_submit_job.png)

**Submitting the job through the Flink Web UI.**  
After selecting the uploaded JAR and configuring the job parameters, the job is submitted to the cluster and begins processing data.

![Starting the data generator](assets/run_generator.png)

**Starting the generator.**  
The Python generator publishes sensor readings to the Kafka input topic and begins delivering data to the running Flink pipeline.

---

## 7. Experiments and Results Analysis

### 7.1. Experiment Methodology

The experiments show how Flink distributes computations across nodes and how this affects their load. They are not controlled laboratory benchmarks, but comparisons of scenarios run on the same infrastructure.

Each scenario is executed once. For every run, snapshots are collected from the Flink Web UI and Grafana, along with basic metrics (throughput, CPU, backpressure, and slots), to compare pipeline behavior across the parallelism variants.

### Experiment A – Streaming 1,000 Sensor Readings/s

**Experiment A plan.**

| Scenario | Parallelism |
|---|---:|
| A1 | 1 |
| A2 | 2 |

The Flink job is started first, followed by the generator at a target rate of 1,000 sensor readings per second. The records are processed online and gradually written to the output topic.

### Experiment B – Streaming 15,000 Sensor Readings/s

**Experiment B plan.**

| Scenario | Parallelism |
|---|---:|
| B1 | 1 |
| B2 | 2 |
| B3 | 4 |

The job is started first, followed by the generator at a rate of 15,000 sensor readings per second. The goal is to examine how changing `parallelism` affects load distribution and whether backpressure or a Kafka-side limit appears.

### Experiment C – Processing a Kafka Backlog

In Experiment C, the generator writes approximately 9,000,000 sensor readings to Kafka before the Flink job is started. The `KafkaSource` then reads the previously collected stream. This is not a separate implementation of the Batch API, and this scenario should not be described as a Batch Job.

**Experiment C plan.**

| Scenario | Parallelism | Sequence |
|---|---:|---|
| C1 | 1 | write 9 million records to Kafka first, then start the job |
| C2 | 2 | write 9 million records to Kafka first, then start the job |
| C3 | 4 | write 9 million records to Kafka first, then start the job |
| C4 | 8 | write 9 million records to Kafka first, then start the job |

Scenario C may reveal the effect of Kafka backlog and read speed, but the result depends on available disk space, configured retention, and the actual partition layout.

The `parallelism=8` variant is diagnostic in nature. The four partitions in the input topic limit the number of parallel subtasks that can simultaneously consume data from the source; however, this does not mean that every downstream operator must also be limited to a parallelism of 4. At `parallelism=8`, some source subtasks may receive no assigned partition, while downstream operators can still run with eight subtasks. The result therefore helps separate source-read scaling, downstream-processing scaling, and actual resource use across the two TaskManagers.

### 7.2. Metrics

**Experiment metrics.**

| Metric | Meaning |
|---|---|
| Records In/s and Records Out/s | data flow visible in Grafana and pipeline stability |
| Records In/s per TaskManager | actual distribution of work between `worker-node-1` and `worker-node-2` |
| Active Subtasks and Cluster Slots | number of active operator subtasks and available or occupied cluster slots |
| CPU Usage [%] per host | impact of the load on worker hosts |
| Backpressure and Busy Time | indication of flow restrictions and operator utilization |

`Busy Time` and backpressure are not equivalent. Busy Time describes utilization, whereas backpressure describes flow restriction at the subtask connections. Both metrics can be interpreted together, but neither replaces throughput measurements.

### 7.3. Experiment Results

The results, tables, and screenshots present measurements taken in the demonstration project.

**Overall scenario comparison.**

| Variant | Parallelism | Max Records In/s | Max Records Out/s | Workload split between workers (max Records In/s) | Occupied slots | Max host CPU [%] |
|---|---:|---:|---:|---|---:|---:|
| A1 | 1 | 1.0K | 1.0K | `worker-1: 1.0K`, `worker-2: 0` | 1 | 38.4 |
| A2 | 2 | 1.0K | 1.0K | `worker-1: 480`, `worker-2: 520` | 2 | 38.0 |
| B1 | 1 | 15.3K | 15.3K | `worker-1: 15.3K`, `worker-2: 0` | 1 | 53.6 |
| B2 | 2 | 15.1K | 15.2K | `worker-1: 7.21K`, `worker-2: 7.91K` | 2 | 51.2 |
| B3 | 4 | 15.0K | 15.0K | `worker-1: 7.82K`, `worker-2: 7.21K` | 4 | 53.4 |
| C1 | 1 | 43.2K | 43.2K | `worker-1: 43.2K`, `worker-2: 0` | 1 | 68.8 |
| C2 | 2 | 69.9K | 69.0K | `worker-1: 37.4K`, `worker-2: 39.3K` | 2 | 65.8 |
| C3 | 4 | 100K | 99.4K | `worker-1: 55.6K`, `worker-2: 52.4K` | 4 | 82.3 |
| C4 | 8 | 106K | 106K | `worker-1: 58.5K`, `worker-2: 56.5K` | 8 | 99.0 |

The maximum values for individual hosts and the entire job are calculated independently, so they should not be summed or interpreted as measurements taken at the same instant. They are primarily intended to compare the scale of the load.

**Experiment C – maximum Records In/s.**

| Parallelism | Maximum Records In/s |
|---:|---:|
| 1 | 43.2K |
| 2 | 69.9K |
| 4 | 100K |
| 8 | 106K |

```mermaid
xychart-beta
    title "Experiment C – maximum Records In/s"
    x-axis ["p=1", "p=2", "p=4", "p=8"]
    y-axis "Records In/s (thousands)" 0 --> 120
    bar [43.2, 69.9, 100, 106]
```

### Scenarios A1–A2 (streaming 1,000 sensor readings/s)

![A1 – Flink Web UI](assets/a1/flink.png)
![A1 – Grafana Data Processing and Load Distribution](assets/a1/grafana_data_load.png)
![A1 – Grafana Hardware Monitoring](assets/a1/grafana_hw.png)

In A1, the entire stream is handled by `worker-node-1`. In A2, the load is distributed almost evenly across both workers, but throughput remains unchanged because the generator is limited to 1,000 records/s.

![A2 – Flink Web UI](assets/a2/flink.png)
![A2 – Grafana Data Processing and Load Distribution](assets/a2/grafana_data_load.png)
![A2 – Grafana Hardware Monitoring](assets/a2/grafana_hw.png)

### Scenarios B1–B3 (streaming 15,000 sensor readings/s)

![B1 – Flink Web UI](assets/b1/flink.png)
![B1 – Grafana Data Processing and Load Distribution](assets/b1/grafana_data_load.png)
![B1 – Grafana Hardware Monitoring](assets/b1/grafana_hw.png)

![B2 – Flink Web UI](assets/b2/flink.png)
![B2 – Grafana Data Processing and Load Distribution](assets/b2/grafana_data_load.png)
![B2 – Grafana Hardware Monitoring](assets/b2/grafana_hw.png)

![B3 – Flink Web UI](assets/b3/flink.png)
![B3 – Grafana Data Processing and Load Distribution](assets/b3/grafana_data_load.png)
![B3 – Grafana Hardware Monitoring](assets/b3/grafana_hw.png)

Across all variants, throughput remains close to 15K records/s. The load is distributed across both worker hosts only at a `parallelism` of 2 or 4.

### Scenarios C1–C4 (~9-million-record backlog)

![C1 – Flink Web UI](assets/c1/flink.png)
![C1 – Grafana Data Processing and Load Distribution](assets/c1/grafana_data_load.png)
![C1 – Grafana Hardware Monitoring](assets/c1/grafana_hw.png)

![C2 – Flink Web UI](assets/c2/flink.png)
![C2 – Grafana Data Processing and Load Distribution](assets/c2/grafana_data_load.png)
![C2 – Grafana Hardware Monitoring](assets/c2/grafana_hw.png)

![C3 – Flink Web UI](assets/c3/flink.png)
![C3 – Grafana Data Processing and Load Distribution](assets/c3/grafana_data_load.png)
![C3 – Grafana Hardware Monitoring](assets/c3/grafana_hw.png)

![C4 – Flink Web UI](assets/c4/flink.png)
![C4 – Grafana Data Processing and Load Distribution](assets/c4/grafana_data_load.png)
![C4 – Grafana Hardware Monitoring](assets/c4/grafana_hw.png)

In the backlog scenarios, the scale is substantially higher: approximately 43K/s at `p=1` to approximately 106K/s at `p=8`, with a noticeable increase in worker CPU load.

### 7.4. Results Analysis

The results confirm the main objective of the project: Flink distributes computations across worker nodes, which is reflected in their resource utilization. This is visible in the `Records In/s by TaskManager` panels and in the hardware sections showing CPU/RAM usage.

In Experiments A and B, increasing `parallelism` did not improve throughput because the generator maintained a constant input rate (approximately 1K/s and 15K/s, respectively). Since the input rate was fixed, these scenarios do not establish the maximum throughput of a single machine or the entire pipeline. Their main effect was to redistribute part of the workload from one worker to two.

The backlog scenario C showed the strongest scaling. The increase from approximately 43K/s at `p=1` to approximately 100K/s at `p=4` was substantial and clearly visible. Moving from `p=4` to `p=8` produced a smaller gain, reaching approximately 106K/s. In this variant, maximum CPU load reached 99%, indicating that the workers' computational resources were nearly fully utilized and helping to explain the limited additional throughput. The four partitions in the input topic may also have contributed to the diminishing gains, as they limit the number of source subtasks that can actively consume data.

Backpressure increased with the load in scenario C (especially at the source operator), but did not cause the pipeline to collapse: `Records In/s` and `Records Out/s` remained close to one another. This means that the pipeline remained stable, although at the highest parallelism levels the cost of further scaling became less favorable.

---

## 8. Summary and Conclusions

The demonstration project illustrates a complete stream-processing path: the generator publishes data to Kafka, Flink reads the records, performs validation and keyed state aggregation, and the result is written to a second Kafka topic. Monitoring makes it possible to correlate flow metrics with CPU and memory load.

The key implementation is a 20-element moving average per `sensor_id`, rather than Event Time, time windows, or batch operations. Each sensor maintains separate state through `KeyedProcessFunction`, illustrating why `keyBy` is essential for correctly partitioning state.

The scenarios confirm two practical points:

1. At a constant data arrival rate (A and B), increasing `parallelism` improved load distribution across hosts but did not increase throughput.
2. In the backlog experiment (C), greater parallelism accelerated data reads and processing, although the gains decreased at higher `parallelism` values.

The results are observational and refer to the project's specific hardware and software configurations. The absence of repeated trials means that they cannot establish measurement variability or support universal conclusions about Apache Flink performance.

The project's educational value therefore lies not in “performance records,” but in clearly demonstrating the relationship between **parallelism configuration, workload distribution, and scaling limits in a real Flink DataStream pipeline**.

---

## 9. Sources and Documentation

### Project Repository

- [chronomanta/flink_demo](https://github.com/chronomanta/flink_demo) – source code for the demonstration project, Docker Compose configuration, and startup instructions

### Apache Flink Documentation

The following links describe Apache Flink models and mechanisms; the project values and configurations refer to version 2.3.1.

- [Apache Flink — Main Documentation](https://nightlies.apache.org/flink/flink-docs-release-2.3/)
- [Flink DataStream API](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/overview/)
- [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/overview/)
- [Flink Kafka Connector](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/)
- [Flink State and Fault Tolerance](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/state/)
- [Flink Checkpoints](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/checkpointing/)
- [Flink Parallelism](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/execution/parallel_execution/)

### Documentation for the Other Technologies Used

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [Apache Kafka KRaft overview](https://kafka.apache.org/documentation/#kraft)
- [Prometheus documentation](https://prometheus.io/docs/)
- [Grafana documentation](https://grafana.com/docs/grafana/latest/)
- [Kafka UI GitHub repository](https://github.com/provectus/kafka-ui)

---
