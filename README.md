# Apache Flink + Apache Kafka – IoT Stream Processing (Demo)

This demo project shows IoT stream processing with **Apache Flink** and **Apache Kafka** as both source and sink.

The environment is intentionally simple: **no HA, no production security hardening, and no production-grade extras**. The goal is to demonstrate parallelism, operator workload distribution, and distributed scaling.

## Architecture (Summary)

- **Control node (`192.168.0.100`)**:
  - Kafka 4.4.0 (single-node KRaft)
  - Flink JobManager 2.3.1
  - Kafka UI (`http://192.168.0.100:8080`)
  - Prometheus
  - Grafana
  - Node Exporter
  - IoT data generator (Python)
- **Worker node #1 (`192.168.0.101`)**:
  - Flink TaskManager
  - Node Exporter
- **Worker node #2 (`192.168.0.102`)**:
  - Flink TaskManager
  - Node Exporter

Data flow:

`Generator -> Kafka(topic: sensor-data) -> Flink -> Kafka(topic: sensor-processed)`

## Requirements

- Docker + Docker Compose on each machine
- Python 3 (generator)
- Java 17 + Maven (Flink job)
- LAN connectivity between hosts (`192.168.0.100`, `192.168.0.101`, `192.168.0.102`)

## Startup

0. Set your own values in `.env` files (sample values are provided by default):
   - `docker/control-node/.env`
   - `docker/worker-node-1/.env`
   - `docker/worker-node-2/.env`
   - Control hosts use `CONTROL_NODE_IP`; worker hosts use `TASKMANAGER_IP`.
   - Grafana credentials use `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD`.
1. **Control node (Kafka + JobManager host)**
   - run `cd docker/control-node && docker compose --env-file .env up -d`
2. **Worker node #1 (TaskManager)**
   - run `cd docker/worker-node-1 && docker compose --env-file .env up -d`
3. **Worker node #2 (TaskManager)**
   - run `cd docker/worker-node-2 && docker compose --env-file .env up -d`
4. Prometheus will be available at `http://192.168.0.100:9090`.
5. Grafana will be available at `http://192.168.0.100:3000`.
6. Run the generator and Flink job from `generator/` and `flink-job/`.

## Monitoring (Prometheus)

- Flink Prometheus Reporter runs on all Flink processes (JobManager + 2x TaskManager) on port `9250`.
- Metrics endpoints:
  - `http://192.168.0.100:9250/metrics`
  - `http://192.168.0.101:9250/metrics`
  - `http://192.168.0.102:9250/metrics`
- Node Exporter runs on all hosts on port `9100`:
  - `http://192.168.0.100:9100/metrics`
  - `http://192.168.0.101:9100/metrics`
  - `http://192.168.0.102:9100/metrics`
- Prometheus:
  - UI: `http://192.168.0.100:9090`
  - scrape interval: `5s`
  - targets: 3 Flink endpoints + 3 Node Exporter endpoints
- Grafana:
  - UI: `http://192.168.0.100:3000`
  - auto-provisioned Prometheus datasource (`http://127.0.0.1:9090`)
  - dashboard: `Flink IoT Demo – Cluster Monitoring`
  - default login: `admin` / `change-me` (change in `docker/control-node/.env` before first startup)

Example PromQL queries:

- `up{job="flink"}`
- `flink_jobmanager_numRunningJobs`
- `flink_taskmanager_Status_JVM_CPU_Load`
- `{job="flink", __name__=~"flink_.*"}`

## Detailed Documentation

- Architecture: `docs/architecture.md`
- Experiment plan: `docs/experiments.md`
- Monitoring: `docs/monitoring.md`
- Generator: `generator/README.md`
- Flink job (Java/Maven): `flink-job/README.md`
