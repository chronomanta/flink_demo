# Apache Flink + Apache Kafka – IoT Stream Processing (Demo)

Projekt demonstracyjny pokazujący przetwarzanie strumieniowe IoT w **Apache Flink** z użyciem **Apache Kafka** jako źródła i ujścia danych.

To środowisko jest celowo proste: **bez HA, bez security hardeningu i bez komponentów produkcyjnych**. Celem jest nauka parallelism, podziału pracy operatorów i skalowania rozproszonego.

## Architektura (skrót)

- **Control node (`192.168.0.100`)**:
  - Kafka 4.4.0 (single-node KRaft)
  - Flink JobManager 2.1.1
  - Kafka UI
  - Prometheus
  - Grafana
  - Node Exporter
  - generator danych IoT (Python)
- **Worker node #1 (`192.168.0.101`)**:
  - Flink TaskManager
  - Node Exporter
- **Worker node #2 (`192.168.0.102`)**:
  - Flink TaskManager
  - Node Exporter

Przepływ danych:

`Generator -> Kafka(topic: sensor-data) -> Flink -> Kafka(topic: sensor-processed)`

## Wymagania

- Docker + Docker Compose na każdej maszynie
- Python 3 (generator)
- Java 17 + Maven (job Flink)
- Sieć LAN z komunikacją między hostami (`192.168.0.100`, `192.168.0.101`, `192.168.0.102`)

## Uruchamianie (etap szkieletu)

> Na tym etapie nie ma jeszcze pełnej logiki generatora ani Flink joba.

0. Ustaw własne adresy IP w plikach `.env` (domyślnie są tam wartości przykładowe):
   - `docker/latte-panda/.env`
   - `docker/hp-t620-1/.env`
   - `docker/hp-t620-2/.env`

1. **Control node (host z Kafka + JobManager)**
   - uruchom `docker/latte-panda/docker-compose.yml`
2. **Worker node #1 (TaskManager)**
   - uruchom `docker/hp-t620-1/docker-compose.yml`
3. **Worker node #2 (TaskManager)**
   - uruchom `docker/hp-t620-2/docker-compose.yml`
4. Prometheus będzie dostępny na `http://192.168.0.100:9090`.
5. Grafana będzie dostępna na `http://192.168.0.100:3000`.
6. Generator i job Flink uruchamiaj z modułów `generator/` i `flink-job/`.

## Monitoring (Prometheus)

- Flink Prometheus Reporter działa na wszystkich procesach Flink (JobManager + 2x TaskManager) na porcie `9250`.
- Endpointy metryk:
  - `http://192.168.0.100:9250/metrics`
  - `http://192.168.0.101:9250/metrics`
  - `http://192.168.0.102:9250/metrics`
- Node Exporter działa na wszystkich hostach na porcie `9100`:
  - `http://192.168.0.100:9100/metrics`
  - `http://192.168.0.101:9100/metrics`
  - `http://192.168.0.102:9100/metrics`
- Prometheus:
  - UI: `http://192.168.0.100:9090`
  - scrape interval: `5s`
  - targety: 3 endpointy Flinka + 3 endpointy Node Exportera
- Grafana:
  - UI: `http://192.168.0.100:3000`
  - automatycznie provisionowane źródło Prometheus (`http://127.0.0.1:9090`)
  - dashboard: `Flink IoT Demo – Cluster Monitoring`
  - login startowy: `admin` / `change-me` (zmień w `docker/latte-panda/.env` przed pierwszym uruchomieniem)

Przykładowe zapytania PromQL:

- `up{job="flink"}`
- `flink_jobmanager_numRunningJobs`
- `flink_taskmanager_Status_JVM_CPU_Load`
- `{job="flink", __name__=~"flink_.*"}`

## Dokumentacja szczegółowa

- Architektura: `docs/architecture.md`
- Plan eksperymentów: `docs/experiments.md`
- Monitoring: `docs/monitoring.md`
- Generator: `generator/README.md`
- Flink job (Java/Maven): `flink-job/README.md`
