# Demo Environment Architecture

## Goal

This environment is used only to demonstrate Apache Flink + Apache Kafka in a LAN setup:

- stream processing,
- parallelism and workload distribution,
- distributed scaling across multiple hosts.

This is **not a production environment**: no HA, no hardened security, and no redundancy.

## Data Flow

`Generator (Python) -> Kafka topic: sensor-data -> Flink Job -> Kafka topic: sensor-processed`

## Architecture Diagram

```text
+----------------------------+                  +--------------------------+
| 192.168.0.101              |                  | 192.168.0.102            |
| Worker node #1             |                  | Worker node #2           |
| - Flink TaskManager        |                  | - Flink TaskManager      |
| - Node Exporter :9100      |                  | - Node Exporter :9100    |
| - Flink metrics :9250      |                  | - Flink metrics :9250    |
+-------------+--------------+                  +-------------+------------+
              |                                                   |
              | Flink RPC / data                                 | Flink RPC / data
              v                                                   v
+-------------+---------------------------------------------------+------------+
| 192.168.0.100 (Control node)                                                  |
| - Kafka :9092                                                                 |
| - Kafka UI :8080                                                              |
| - Flink JobManager :8081                                                      |
| - Flink metrics :9250                                                         |
| - Prometheus :9090  <---- scrapes :9250 (Flink) and :9100 (Node Exporter)   |
| - Grafana :3000   <----- uses Prometheus datasource                           |
| - Node Exporter :9100                                                         |
+--------------------------------------------------------------------------------+
```

## Flink Component Roles

- **JobManager (Control node, `192.168.0.100`)**:
  - accepts submitted jobs,
  - plans operator graph execution,
  - manages checkpointing and coordination.
- **TaskManager #1 (Worker node #1, `192.168.0.101`)**:
  - executes operator subtasks.
- **TaskManager #2 (Worker node #2, `192.168.0.102`)**:
  - executes operator subtasks.

## Service Placement

- **Control node (`192.168.0.100`)**
  - Apache Kafka 4.4.0 (single-node KRaft)
  - Flink JobManager 2.3.1
  - Kafka UI (`http://192.168.0.100:8080`)
  - Prometheus (`http://192.168.0.100:9090`)
  - Grafana (`http://192.168.0.100:3000`)
  - Node Exporter (`http://192.168.0.100:9100/metrics`)
  - IoT generator (Python)
- **Worker node #1 (`192.168.0.101`)**
  - Flink TaskManager
  - Node Exporter (`http://192.168.0.101:9100/metrics`)
- **Worker node #2 (`192.168.0.102`)**
  - Flink TaskManager
  - Node Exporter (`http://192.168.0.102:9100/metrics`)

IP addresses in this document are examples. Replace them with values matching your infrastructure.

## Flink Monitoring (Prometheus)

Flink 2.3.1 uses Prometheus Reporter:

- `metrics.reporter.prom.factory.class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory`
- `metrics.reporter.prom.port: 9250`

Flink metrics endpoints (Prometheus Reporter):

- `http://192.168.0.100:9250/metrics` (JobManager)
- `http://192.168.0.101:9250/metrics` (TaskManager #1)
- `http://192.168.0.102:9250/metrics` (TaskManager #2)

System metrics endpoints (Node Exporter):

- `http://192.168.0.100:9100/metrics`
- `http://192.168.0.101:9100/metrics`
- `http://192.168.0.102:9100/metrics`

Prometheus scrapes Flink and Node Exporter endpoints (6 total targets) and exposes the UI at:

- `http://192.168.0.100:9090`

Grafana uses Prometheus via `http://127.0.0.1:9090` and automatically loads the dashboard `Flink IoT Demo – Cluster Monitoring`.

## Kafka Topics

- **`sensor-data`**:
  - input for the Flink job,
  - partition count: **4**.
- **`sensor-processed`**:
  - output from the Flink job,
  - partition count: **4**,
  - prepared for processed result consumers.

In the single-node KRaft setup, both topics are stored on one broker. With replication factor 1, every partition has a single copy and no additional replicas are created.
