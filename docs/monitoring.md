# Flink and Host Monitoring (Prometheus + Grafana + Node Exporter)

## Scope

Monitoring includes:

- Flink metrics from port `9250` (JobManager + 2x TaskManager),
- host system metrics from Node Exporter (`9100`) on all three machines,
- visualization in Grafana.

## Endpoints

### Flink metrics

- `http://192.168.0.100:9250/metrics` (JobManager)
- `http://192.168.0.101:9250/metrics` (TaskManager #1)
- `http://192.168.0.102:9250/metrics` (TaskManager #2)

### Node Exporter metrics

- `http://192.168.0.100:9100/metrics`
- `http://192.168.0.101:9100/metrics`
- `http://192.168.0.102:9100/metrics`

### UI

- Prometheus: `http://192.168.0.100:9090`
- Grafana: `http://192.168.0.100:3000`

## Service Configuration

### Prometheus

- image: `prom/prometheus:v2.55.1`
- config: `docker/control-node/prometheus/prometheus.yml`
- scrape interval: `5s`
- jobs:
  - `flink` (3 targets),
  - `node` (3 targets, `node` label).

### Node Exporter

- image: `prom/node-exporter:v1.8.2`
- runs on all hosts (`network_mode: host`, `restart: unless-stopped`)
- port: `9100`
- host mounts:
  - `/proc:/host/proc:ro`
  - `/sys:/host/sys:ro`
  - `/:/rootfs:ro,rslave`
- arguments:
  - `--path.procfs=/host/proc`
  - `--path.sysfs=/host/sys`
  - `--path.rootfs=/rootfs`

### Grafana

- image: `grafana/grafana:11.6.0`
- datasource (provisioning): Prometheus `http://127.0.0.1:9090`
- dashboard: `Flink IoT Demo – Cluster Monitoring`

## Dashboard Sections

- **A – Data Processing**: Flink Records In/Out and throughput.
- **B – Load Distribution**: throughput, active subtasks, slots, backpressure, and busy time.
- **C – JVM Memory**: TaskManager heap usage.
- **D – Infrastructure Availability**: `up{job="flink"}`.
- **E – Hardware Monitoring**:
  - CPU Usage [%],
  - CPU Usage per Core,
  - RAM Usage [%],
  - RAM Used [GiB],
  - Network Throughput [MiB/s],
  - Disk I/O [MiB/s],
  - System Load (1/5/15),
  - correlation panel `CPU vs Records In (TaskManager nodes)`.

W sekcji **E – Hardware Monitoring** dashboard domyślnie pokazuje tylko węzły worker (`worker-node-*`). `control-node` jest odfiltrowany, aby skupić porównanie zasobów na hostach wykonujących zadania TaskManagera.

## Start and Stop

### Control node (`192.168.0.100`)

```bash
cd docker/control-node
docker compose --env-file .env up -d prometheus grafana node-exporter
docker compose restart prometheus grafana
```

### Worker node #1 (`192.168.0.101`)

```bash
cd docker/worker-node-1
docker compose --env-file .env up -d taskmanager node-exporter
```

### Worker node #2 (`192.168.0.102`)

```bash
cd docker/worker-node-2
docker compose --env-file .env up -d taskmanager node-exporter
```

Stop:

```bash
docker compose stop node-exporter
```

## Verification

1. Node Exporter endpoints:

```bash
curl -s http://192.168.0.100:9100/metrics | head
curl -s http://192.168.0.101:9100/metrics | head
curl -s http://192.168.0.102:9100/metrics | head
```

2. Target status:

- `http://192.168.0.100:9090/targets`
- expected: 6 targets `UP` (`3x flink` + `3x node`).

3. Example PromQL queries:

- `up{job="node"}`
- `100 * (1 - avg by (node) (rate(node_cpu_seconds_total{job="node",mode="idle"}[1m])))`
- `100 * (1 - (node_memory_MemAvailable_bytes{job="node"} / node_memory_MemTotal_bytes{job="node"}))`
- `sum(rate(flink_taskmanager_job_task_numRecordsIn[1m]))`

4. In Grafana:

- open `Flink IoT Demo – Cluster Monitoring`,
- run the generator + Flink job,
- verify that sections B and E refresh every `5s`.
