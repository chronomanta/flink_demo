# Monitoring Flinka i hostów (Prometheus + Grafana + Node Exporter)

## Zakres

Monitoring obejmuje:

- metryki Flinka z portu `9250` (JobManager + 2x TaskManager),
- metryki systemowe hostów z Node Exporter (`9100`) na wszystkich trzech komputerach,
- wizualizację w Grafanie.

## Endpointy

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

## Konfiguracja usług

### Prometheus

- obraz: `prom/prometheus:v2.55.1`
- konfiguracja: `docker/latte-panda/prometheus/prometheus.yml`
- scrape interval: `5s`
- joby:
  - `flink` (3 targety),
  - `node` (3 targety, etykieta `node`).

### Node Exporter

- obraz: `prom/node-exporter:v1.8.2`
- uruchamiany na wszystkich hostach (`network_mode: host`, `restart: unless-stopped`)
- port: `9100`
- montowania hosta:
  - `/proc:/host/proc:ro`
  - `/sys:/host/sys:ro`
  - `/:/rootfs:ro,rslave`
- argumenty:
  - `--path.procfs=/host/proc`
  - `--path.sysfs=/host/sys`
  - `--path.rootfs=/rootfs`

### Grafana

- obraz: `grafana/grafana:11.6.0`
- datasource (provisioning): Prometheus `http://127.0.0.1:9090`
- dashboard: `Flink IoT Demo – Cluster Monitoring`

## Sekcje dashboardu

- **A – Przetwarzanie danych**: Records In/Out i throughput Flinka.
- **B – Rozłożenie obciążenia**: throughput, aktywne subtaski, sloty, backpressure i busy time.
- **C – Pamięć JVM**: heap TaskManagerów.
- **D – Dostępność infrastruktury**: `up{job="flink"}`.
- **E – Monitoring sprzętowy**:
  - CPU Usage [%],
  - CPU Usage per Core,
  - RAM Usage [%],
  - RAM Used [GiB],
  - Disk Usage [%],
  - Disk I/O [MiB/s],
  - System Load (1/5/15),
  - Host Availability (`up{job="node"}`),
  - panel korelacyjny `CPU vs Records In (TaskManager nodes)`.

## Start i stop

### Control node (`192.168.0.100`)

```bash
cd docker/latte-panda
docker compose --env-file .env up -d prometheus grafana node-exporter
docker compose restart prometheus grafana
```

### Worker node #1 (`192.168.0.101`)

```bash
cd docker/hp-t620-1
docker compose --env-file .env up -d taskmanager node-exporter
```

### Worker node #2 (`192.168.0.102`)

```bash
cd docker/hp-t620-2
docker compose --env-file .env up -d taskmanager node-exporter
```

Stop:

```bash
docker compose stop node-exporter
```

## Weryfikacja

1. Endpointy Node Exporter:

```bash
curl -s http://192.168.0.100:9100/metrics | head
curl -s http://192.168.0.101:9100/metrics | head
curl -s http://192.168.0.102:9100/metrics | head
```

2. Status targetów:

- `http://192.168.0.100:9090/targets`
- oczekiwane: 6 targetów `UP` (`3x flink` + `3x node`).

3. Przykładowe zapytania PromQL:

- `up{job="node"}`
- `100 * (1 - avg by (node) (rate(node_cpu_seconds_total{job="node",mode="idle"}[1m])))`
- `100 * (1 - (node_memory_MemAvailable_bytes{job="node"} / node_memory_MemTotal_bytes{job="node"}))`
- `sum(rate(flink_taskmanager_job_task_numRecordsIn[1m]))`

4. W Grafanie:

- otwórz `Flink IoT Demo – Cluster Monitoring`,
- uruchom generator + job Flinka,
- sprawdź, czy sekcje B i E aktualizują się co `5s`.
