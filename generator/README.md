# Generator danych IoT (Python)

Generator publikuje dane IoT do Kafka topic `sensor-data` używając `sensor_id` jako klucza wiadomości, co stabilizuje przypisanie czujnika do tej samej partycji.

## Co generuje

- domyślnie 20 czujników,
- 5 budynków i różne pomieszczenia,
- pomiary: temperatura, wilgotność, ciśnienie,
- realistyczny, stopniowy dryf wartości + sporadyczne anomalie.

Format wiadomości JSON:

- `sensor_id`
- `building_id`
- `room_id`
- `timestamp` (UTC, ISO 8601)
- `temperature`
- `humidity`
- `pressure`

## Wymagania

- Python 3
- działająca Kafka
- zależność z `requirements.txt`

## Instalacja

```bash
cd generator
./setup_venv.sh
source .venv/bin/activate
```

Alternatywnie ręcznie:

```bash
cd generator
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Konfiguracja i parametry CLI

```bash
python src/generator.py --help
```

Parametry:

- `--rate` – docelowa liczba wiadomości/s (domyślnie `10`)
- `--sensors` – liczba czujników (domyślnie `20`)
- `--duration` – czas działania w sekundach, `0` = bez limitu (domyślnie `0`)
- `--bootstrap-servers` – adres Kafki (domyślnie `192.168.0.100:9092`)
- `--topic` – nazwa topicu (domyślnie `sensor-data`)

## Uruchamianie

```bash
python src/generator.py
python src/generator.py --rate 100 --sensors 20 --duration 300
python src/generator.py --rate 500 --sensors 50 --duration 60
```

Przykład z własnym adresem Kafki:

```bash
python src/generator.py --bootstrap-servers 192.168.0.100:9092
```

## Zachowanie w trakcie pracy

- generator raportuje co kilka sekund:
  - liczbę poprawnie wysłanych wiadomości,
  - bieżącą przepustowość (`msg/s`),
  - liczbę błędów wysyłki.
- `Ctrl+C` zatrzymuje generator w kontrolowany sposób (flush + close producenta).

## Rozwiązywanie problemów

Jeśli generator nie wysyła danych mimo poprawnego `--bootstrap-servers`, sprawdź konfigurację Kafka `KAFKA_ADVERTISED_LISTENERS`.
Broker może zwracać klientowi inny adres niż bootstrap (np. przykładowy adres z `.env`), co blokuje wysyłkę.

Generator wykonuje na starcie krótki test dostarczenia wiadomości. Jeśli zakończy się błędem, program przerwie pracę od razu z komunikatem diagnostycznym zamiast zawieszać się na timeoutach.
