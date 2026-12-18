# Architektura środowiska demonstracyjnego

## Cel

Środowisko służy wyłącznie do demonstracji Apache Flink + Apache Kafka w LAN:

- przetwarzanie strumieniowe,
- parallelism i podział pracy,
- skalowanie rozproszone na wielu hostach.

To **nie jest środowisko produkcyjne**: brak HA, brak twardych zabezpieczeń i brak redundancji.

## Przepływ danych

`Generator (Python) -> Kafka topic: sensor-data -> Flink Job -> Kafka topic: sensor-processed`

## Schemat architektury

```text
+----------------------------+                  +--------------------------+
| 192.168.0.101              |                  | 192.168.0.102             |
| Worker node #1            |                  | Worker node #2           |
| - Flink TaskManager       |                  | - Flink TaskManager      |
| - Node Exporter :9100     |                  | - Node Exporter :9100    |
| - Flink metrics :9250     |                  | - Flink metrics :9250    |
+-------------+--------------+                  +-------------+------------+
              |                                                   |
              | Flink RPC / data                                 | Flink RPC / data
              v                                                   v
+-------------+---------------------------------------------------+------------+
| 192.168.0.100 (Control node)                                                  |
| - Kafka :9092                                                                 |
| - Flink JobManager :8081                                                      |
| - Flink metrics :9250                                                         |
| - Prometheus :9090  <---- scrapes :9250 (Flink) and :9100 (Node Exporter)   |
| - Grafana :3000   <----- uses Prometheus datasource                           |
| - Node Exporter :9100                                                         |
+--------------------------------------------------------------------------------+
```

## Role komponentów Flinka

- **JobManager (Control node, `192.168.0.100`)**:
  - przyjmuje job,
  - planuje wykonanie grafu operatorów,
  - zarządza checkpointingiem i koordynacją.
- **TaskManager #1 (Worker node #1, `192.168.0.101`)**:
  - wykonuje subtaski operatorów.
- **TaskManager #2 (Worker node #2, `192.168.0.102`)**:
  - wykonuje subtaski operatorów.

## Rozmieszczenie usług

- **Control node (`192.168.0.100`)**
  - Apache Kafka 4.4.0 (single-node KRaft)
  - Flink JobManager 2.1.1
  - Kafka UI
  - Prometheus (`http://192.168.0.100:9090`)
  - Grafana (`http://192.168.0.100:3000`)
  - Node Exporter (`http://192.168.0.100:9100/metrics`)
  - generator IoT (Python)
- **Worker node #1 (`192.168.0.101`)**
  - Flink TaskManager
  - Node Exporter (`http://192.168.0.101:9100/metrics`)
- **Worker node #2 (`192.168.0.102`)**
  - Flink TaskManager
  - Node Exporter (`http://192.168.0.102:9100/metrics`)

Adresy IP w tym dokumencie są przykładowe. Ustaw właściwe wartości pod swoją infrastrukturę.

## Monitoring Flinka (Prometheus)

Flink 2.1.1 używa Prometheus Reporter:

- `metrics.reporter.prom.factory.class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory`
- `metrics.reporter.prom.port: 9250`

Endpointy metryk Flinka (Prometheus Reporter):

- `http://192.168.0.100:9250/metrics` (JobManager)
- `http://192.168.0.101:9250/metrics` (TaskManager #1)
- `http://192.168.0.102:9250/metrics` (TaskManager #2)

Endpointy metryk systemowych (Node Exporter):

- `http://192.168.0.100:9100/metrics`
- `http://192.168.0.101:9100/metrics`
- `http://192.168.0.102:9100/metrics`

Prometheus scrape’uje endpointy Flinka i Node Exportera (łącznie 6 targetów) i udostępnia UI na:

- `http://192.168.0.100:9090`

Grafana korzysta z Prometheusa przez `http://127.0.0.1:9090` i automatycznie ładuje dashboard `Flink IoT Demo – Cluster Monitoring`.

## Topiki Kafka

- **`sensor-data`**:
  - wejście dla joba Flinka,
  - liczba partycji: **4**.
- **`sensor-processed`**:
  - wyjście z joba Flinka,
  - przygotowany do odbioru wyników przetwarzania.

W trybie single-node KRaft wszystkie repliki pozostają lokalne (RF=1).
