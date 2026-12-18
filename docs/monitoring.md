# Monitoring Flinka w Prometheus

## Zakres

W środowisku demonstracyjnym Prometheus zbiera metryki Flinka, a Grafana je wizualizuje. Node Exporter nie jest częścią tego etapu. Metryki zbierane są z:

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

## Grafana

Grafana:

- obraz: `grafana/grafana:11.6.0`
- URL: `http://192.168.0.100:3000`
- korzysta z trwałego wolumenu `grafana-data`
- automatycznie używa Prometheusa: `http://127.0.0.1:9090`
- automatycznie ładuje dashboard: `Flink IoT Demo – Cluster Monitoring`

Źródła konfiguracji:

- datasource: `docker/latte-panda/grafana/provisioning/datasources/prometheus.yml`
- provider dashboardów: `docker/latte-panda/grafana/provisioning/dashboards/dashboards.yml`
- JSON dashboardu: `docker/latte-panda/grafana/dashboards/flink-iot-demo.json`

## Logowanie i hasło

Przed pierwszym startem ustaw w `docker/latte-panda/.env`:

```bash
GRAFANA_ADMIN_USER=admin
GRAFANA_ADMIN_PASSWORD=zmien-mnie
```

Przykładowe dane z repozytorium to `admin` / `change-me` i nie powinny być używane jako hasło docelowe.

Po pierwszym uruchomieniu dane administratora są przechowywane w wolumenie `grafana-data`. Zmianę istniejącego hasła wykonaj w Grafanie przez profil użytkownika albo CLI:

```bash
docker exec -it grafana grafana cli admin reset-admin-password 'nowe-haslo'
```

Zmiana `GRAFANA_ADMIN_PASSWORD` w `.env` dotyczy pierwszej inicjalizacji nowego wolumenu; nie nadpisuje automatycznie hasła już zapisanego w istniejącej bazie Grafany.

## Dashboard

Dashboard `Flink IoT Demo – Cluster Monitoring` jest podzielony na sekcje:

- **Przetwarzanie danych**: Records In/Out i przepustowość,
- **Rozłożenie obciążenia**: porównanie TaskManagerów, aktywne taski i sloty,
- **Pamięć JVM**: heap TaskManagerów,
- **Dostępność infrastruktury**: `up{job="flink"}`.

Domyślnie odświeża się co 5 sekund i pokazuje ostatnie 15 minut. Zmienne `Job` i `Node` pozwalają filtrować widok. Kolejne panele można dodać w UI, a następnie zapisać w dashboardzie; do trwałego przechowywania zmian w repozytorium należy wyeksportować JSON i zastąpić `flink-iot-demo.json`.

## Start i stop

Na control node:

```bash
cd docker/latte-panda
docker compose --env-file .env up -d prometheus grafana
docker compose restart grafana
docker compose stop grafana
docker compose start grafana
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
