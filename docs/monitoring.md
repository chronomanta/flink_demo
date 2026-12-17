# Monitoring Flinka w Prometheus

## Zakres

W środowisku demonstracyjnym działa tylko Prometheus (bez Grafany i bez Node Exportera). Celem jest zbieranie metryk z:

- JobManager (`192.168.0.100:9250`)
- TaskManager #1 (`192.168.0.101:9250`)
- TaskManager #2 (`192.168.0.102:9250`)

## Flink Prometheus Reporter

Na wszystkich procesach Flink ustawiono:

```yaml
metrics.reporter.prom.factory.class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory
metrics.reporter.prom.port: 9250
```

W obrazie `flink:2.1.1-scala_2.12` plugin jest dostępny natywnie:

- `/opt/flink/plugins/metrics-prometheus/flink-metrics-prometheus-2.1.1.jar`

## Konfiguracja Prometheusa

Pliki:

- Compose: `docker/latte-panda/docker-compose.yml`
- Konfiguracja scrape: `docker/latte-panda/prometheus/prometheus.yml`
- W kontenerze konfiguracja jest montowana jako `/config/prometheus.yml`.

Prometheus:

- obraz: `prom/prometheus:v2.55.1`
- URL: `http://192.168.0.100:9090`
- scrape interval: `5s`
- tryb sieci: `network_mode: host`
- targety Flinka są wpisane jawnie (zahardkodowane IP hostów)

## Start i stop

Na control node:

```bash
cd docker/latte-panda
docker compose up -d prometheus
docker compose stop prometheus
docker compose start prometheus
```

## Weryfikacja

1. Endpointy metryk Flinka:

```bash
curl -s http://192.168.0.100:9250/metrics | head
curl -s http://192.168.0.101:9250/metrics | head
curl -s http://192.168.0.102:9250/metrics | head
```

2. Status targetów w Prometheus:

- `http://192.168.0.100:9090/targets`
- wszystkie trzy endpointy powinny mieć status `UP`.

3. Przykładowe zapytania PromQL:

- `up{job="flink"}`
- `flink_jobmanager_numRunningJobs`
- `flink_taskmanager_Status_JVM_CPU_Load`
- `{job="flink", __name__=~"flink_.*"}`

4. Po uruchomieniu joba Flinka:

- sprawdź, czy metryki job/taskmanager rosną i aktualizują się co scrape (`5s`).
