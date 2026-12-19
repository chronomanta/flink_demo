# Przetwarzanie równoległe i rozproszone z Apache Flink w projekcie demonstracyjnym

## Streszczenie

Ten dokument opisuje projekt demonstracyjny, który przetwarza strumień danych czujników przy użyciu Apache Kafki i Apache Flinka. Generator napisany w Pythonie publikuje pomiary do tematu wejściowego Kafki, Apache Flink agreguje dane dla poszczególnych czujników i zapisuje wyniki do tematu wyjściowego. Kontenery Docker uruchamiają Flink, Kafkę, monitorowanie i interfejsy administracyjne na trzech fizycznych komputerach połączonych siecią LAN.

Tekst skupia się na pojęciach równoległości i przetwarzania rozproszonego, implementacji joba oraz metodologii eksperymentów. Liczby wynikowe nie są znane przed wykonaniem pomiarów i zostały zastąpione placeholderami. Materiały graficzne nie zostały tworzone fikcyjnie; wymagają późniejszego wstawienia rzeczywistych zrzutów ekranu i wykresów.

**TABELA 1 – Zakres i stan informacji.**

| Obszar | Informacja potwierdzona w repozytorium lub poleceniu | Stan |
|---|---|---|
| Kafka | Kafka 4.4.0, tematy `sensor-data` i `sensor-processed`, po 4 partycje | Potwierdzona |
| Flink | Job DataStream API, checkpoint co 10 s, `KafkaSource`, `KafkaSink` | Potwierdzona |
| Python | Generator 20 czujników domyślnie, domyślnie 10 odczytów/s | Potwierdzona |
| Docker Compose | Niezależne konfiguracje dla trzech hostów | Potwierdzona |
| Monitoring | Prometheus, Grafana i Node Exporter | Potwierdzony |
| Wyniki eksperymentów | Scenariusze i metryki bez pomiarów | Wymaga uzupełnienia |
| Przykładowe adresy LAN | Control node `.100`; TaskManagery `.101/.102` | Potwierdzona |
| Wersja Flinka | `2.3.1` w `pom.xml` i obrazach Docker Compose | Potwierdzona |

---

## 1. Wprowadzenie do przetwarzania równoległego i rozproszonego

### 1.1. Dlaczego sekwencyjne przetwarzanie nie zawsze wystarcza

W tradycyjnym podejściu sekwencyjnym dane są przetwarzane krok po kroku przez jeden strumień wykonania. To rozwiązanie bywa wystarczające przy małych wolumenach, ale szybko staje się ograniczeniem w kontekście **big data**, gdzie rosną jednocześnie: liczba rekordów, tempo napływu danych i koszt obliczeń na rekord.

**Przetwarzanie równoległe** polega na jednoczesnym wykonywaniu wielu części tego samego zadania. Najprostszy przypadek to problemy typu **embarrassingly parallel** — takie, w których dane można podzielić na niezależne fragmenty i przetworzyć bez kosztownej synchronizacji między wątkami lub procesami.

**Przetwarzanie rozproszone** oznacza uruchomienie obliczeń na wielu maszynach (lub procesach na różnych hostach), które komunikują się przez sieć. Równoległość i rozproszenie są powiązane, ale nie tożsame:

- równoległość opisuje „ile rzeczy dzieje się naraz”,
- rozproszenie opisuje „gdzie te rzeczy się dzieją” (na ilu węzłach),
- system może być równoległy bez rozproszenia (wiele rdzeni jednej maszyny),
- system może być rozproszony i jednocześnie silnie równoległy (wiele maszyn, wiele rdzeni).

W praktyce skaluje się system na dwa sposoby:

- **skalowanie wertykalne (vertical scaling)**: wzmacnianie pojedynczej maszyny (więcej CPU, RAM, szybszy dysk),
- **skalowanie horyzontalne (horizontal scaling)**: dodawanie kolejnych maszyn i podział obciążenia.

Wertykalne skalowanie jest prostsze operacyjnie, ale ma twardy limit sprzętowy i kosztowy. Horyzontalne skalowanie daje większy potencjał wzrostu, ale wymaga rozwiązywania problemów podziału danych, koordynacji i odporności na awarie.

Podejście równoległe i rozproszone stosuje się wtedy, gdy wymagane są niski czas przetwarzania, wysoki throughput lub elastyczne skalowanie. Korzyści to przede wszystkim wydajność i odporność na wzrost wolumenu danych; ograniczenia to większa złożoność systemu, koszty komunikacji sieciowej i trudniejsza obserwowalność.

### 1.2. Przetwarzanie strumieniowe

**Przetwarzanie strumieniowe (stream processing)** oznacza przetwarzanie danych na bieżąco, wraz z ich napływem, zamiast czekania na pełny zbiór wejściowy. Ten model jest szczególnie istotny tam, gdzie dane pojawiają się stale: telemetria, logi, pomiary, zdarzenia aplikacyjne.

W odróżnieniu od przetwarzania wsadowego (batch), gdzie wynik zwykle powstaje po zakończeniu całej partii, stream processing pozwala udostępniać wyniki przyrostowo. W praktyce oba style mogą się uzupełniać: ten sam system może przetwarzać dane „na żywo” i okresowo analizować większe partie.

W kolejnych rozdziałach ten kontekst zostanie odniesiony do konkretnego projektu demonstracyjnego i użytych technologii.

---

## 2. Apache Flink – architektura i możliwości

Apache Flink odpowiada na problemy opisane w punkcie 1: rosnący wolumen danych, konieczność niskich opóźnień oraz potrzebę skalowania horyzontalnego bez ręcznego zarządzania każdym etapem przetwarzania. Jest wart uwagi, ponieważ łączy model strumieniowy z dojrzałymi mechanizmami pracy rozproszonej: równoległe wykonywanie operatorów, stan aplikacyjny (state), checkpointing i kontrolę awarii.

Flink jest platformą do przetwarzania danych, która wspiera zarówno stream processing, jak i batch processing. W praktyce często jest używany przede wszystkim do danych napływających ciągle, ale może również wykonywać zadania nad większymi partiami danych.

### 2.1. Podstawowa architektura: JobManager, TaskManager, Task Slot

W uproszczeniu:

- **JobManager** odpowiada za koordynację wykonania joba (planowanie, przydział zadań, checkpointy, odzyskiwanie),
- **TaskManager** wykonuje właściwe obliczenia,
- **Task Slot** jest logiczną porcją zasobów TaskManagera dostępną dla subtasków.

W modelu pojęciowym:

- **Job** to uruchamiany graf przetwarzania,
- **Operator** to pojedyncza operacja (np. mapowanie, filtrowanie, agregacja),
- **Task** to wykonanie operatora w grafie wykonawczym,
- **Subtask** to równoległa instancja taska.

### 2.2. Parallelism: co oznacza i czego nie oznacza

Parametr `parallelism` określa liczbę równoległych subtasków operatora. To kluczowa dźwignia wydajności, ale nie działa w oderwaniu od reszty systemu.

Zwiększenie parallelismu nie musi dawać liniowego przyspieszenia, ponieważ ograniczeniami mogą być:

- liczba i charakter danych wejściowych,
- nierównomierny rozkład kluczy (data skew),
- koszty komunikacji i serializacji między operatorami,
- przepustowość sinka lub systemów zewnętrznych,
- liczba dostępnych slotów i zasobów CPU/RAM.

Dlatego parallelism należy analizować razem z metrykami obciążenia i backpressure, a nie tylko przez pryzmat wartości konfiguracyjnej.

### 2.3. Operator chaining i slot sharing

**Operator chaining** pozwala łączyć zgodne operatory w jeden łańcuch wykonania, co zwykle zmniejsza narzut komunikacyjny.

**Slot sharing** oznacza, że subtaski różnych operatorów mogą współdzielić zasoby jednego slotu. To ważne rozróżnienie: wysoki parallelism operatora nie oznacza automatycznie, że każdy subtask zajmuje osobny slot wyłącznie dla siebie.

### 2.4. DataStream API (Java) – podstawowe elementy

W DataStream API główne elementy potoku to:

- **Source** – pobieranie danych,
- **Transformations** – przekształcenia strumienia,
- **Sink** – zapis wyniku.

Najczęściej używane operacje:

- `map` – transformacja 1:1,
- `filter` – odrzucanie części rekordów,
- `keyBy` – logiczny podział strumienia na grupy kluczy,
- Process Functions (np. `KeyedProcessFunction`) – bardziej zaawansowana logika, często ze stanem i timerami.

### 2.5. State i jego rola

W strumieniach wynik często zależy od historii, a nie tylko od bieżącego rekordu. Dlatego Flink udostępnia **state**, między innymi:

- `ValueState` – pojedyncza wartość na klucz,
- `ListState` – lista wartości na klucz,
- inne typy stanu (np. mapy) zależnie od potrzeb.

Stan jest ściśle związany z odpornością na awarie: checkpointing i mechanizmy odtwarzania pozwalają wznowić obliczenia z kontrolowaną utratą postępu.

### 2.6. Processing Time i Event Time

**Processing Time** to czas maszyny przetwarzającej rekord.
**Event Time** to czas samego zdarzenia, zwykle zapisany w danych.

W zadaniach strumieniowych rozróżnienie to jest kluczowe, ponieważ wpływa na semantykę okien, obsługę opóźnionych danych i interpretację wyników. Do pracy z Event Time wykorzystuje się watermarki, które sygnalizują postęp czasu zdarzeń.

---

## 3. Projekt demonstracyjny – założenia i środowisko

### 3.1. Cel projektu

Projekt ma demonstracyjnie pokazać przetwarzanie danych z czujników IoT w czasie rzeczywistym. Apache Kafka pełni rolę kolejki odczytów wejściowych, jak i wyników przetworzenia. Apache Flink odczytuje, waliduje i agreguje strumień według identyfikatora czujnika. Pomocniczo użyłem Prometheusa i Grafany aby przedstawić metryki i wizualizacje obciążenia systemu.

Celem eksperymentu jest obserwacja:

- równoległego wykonywania operatorów,
- rozmieszczenia subtasków pomiędzy TaskManagerami,
- zmian throughput,
- obciążenia CPU i pamięci,
- backpressure,

### 3.2. Sprzęt

**TABELA 2 – Sprzęt użyty w eksperymencie**

| Urządzenie | Procesor | RAM | Rola |
|---|---|---:|---|
| LattePanda Sigma | Intel Core i5-1340P | 32 GB | Kafka, Flink JobManager, generator, monitoring |
| HP t620 #1 | AMD GX-415GA | 12 GB | Flink TaskManager |
| HP t620 #2 | AMD GX-415GA | 12 GB | Flink TaskManager |

**TABELA 3 – Przykładowa adresacja środowiska.**

| Rola | Przykładowy adres |
|---|---|
| Kafka, Flink JobManager i monitoring | `192.168.0.100` |
| TaskManager #1 | `192.168.0.101` |
| TaskManager #2 | `192.168.0.102` |

Adresy `.100/.101/.102` są przykładowe. W każdej instalacji należy zastąpić je adresami odpowiadającymi fizycznym hostom i skonfigurować je w plikach `.env`, ustawieniach Prometheusa oraz parametrach generatora i joba.

### 3.3. Oprogramowanie

**TABELA 5 – Rozmieszczenie serwisów.**

| Komputer | Kontenery i usługi |
|---|---|
| LattePanda / control node | Kafka, inicjalizacja tematów, Kafka UI, Flink JobManager, Prometheus, Grafana, Node Exporter |
| HP t620 #1 / worker node #1 | Flink TaskManager, Node Exporter |
| HP t620 #2 / worker node #2 | Flink TaskManager, Node Exporter |

Kontenery są uruchamiane niezależnie na maszynach przez osobne pliki `docker-compose.yml`.

## 4. Architektura i komponenty projektu

### 4.1. Przepływ danych

```text
Generator Python
    |
    | sensor_id jako klucz, JSON jako wartość
    v
Kafka topic sensor-data
    | 4 partycje
    v
KafkaSource Flinka
    |
    v
SensorEventParser -> keyBy(sensor_id)
    |
    v
SensorEventAggregator
    |
    v
KafkaSink
    |
    v
Kafka topic sensor-processed
    | 4 partycje
    v
Konsumenci / badanie wyników
```

**RYSUNEK 3 – Przepływ danych przez system.** Schemat od generatora, przez dwa tematy Kafki i operatory Flinka, do finalnego tematu wyjściowego.

### 4.2. Generator danych w Pythonie

Generator znajduje się w `generator/src/generator.py`. Domyślnie tworzy 20 czujników rozłożonych pomiędzy pięć budynków i maksymalnie osiem pomieszczeń na budynek. Identyfikatory są generowane deterministycznie jako:

- `sensor_id`: `sensor-001`, `sensor-002`, itd.,
- `building_id`: `building-01` do `building-05`,
- `room_id`: `room-01` do `room-08`.

Wiadomość zawiera pola:

**TABELA 6 – Format danych generowanych przez Python.**

| Pole | Typ | Znaczenie |
|---|---|---|
| `sensor_id` | string | identyfikator czujnika używany jako klucz Kafki i klucz Flink |
| `building_id` | string | identyfikator budynku |
| `room_id` | string | identyfikator pomieszczenia |
| `timestamp` | string UTC ISO 8601 | bieżąca wartość czasu systemowego generatora |
| `temperature` | liczba | temperatura, początkowo z zakresu około 20–24.5, aktualizowana ruchem i możliwą anomalią |
| `humidity` | liczba | wilgotność |
| `pressure` | liczba | ciśnienie |

Reprezentatywny rekord JSON ma postać:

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

Przedstawiony czas i wartości nie pochodziły z wykonania eksperymentu i mają charakter formatu ilustracyjnego. Rzeczywisty generator podaje bieżący czas UTC i liczy wartości dynamicznie.

Parametry domyślne generatora i przykład adresu control node to:

```text
--rate 10
--sensors 20
--duration 0
--bootstrap-servers 192.168.0.100:9092
--topic sensor-data
```

Generator ma w kodzie wartości domyślne `.100:9092`. Przed uruchomieniem należy zastąpić ten przykład adresem używanego control node.

Generator można uruchomić z katalogu `generator`:

```bash
cd generator
python src/generator.py --help
python src/generator.py --rate 1000 --sensors 20 --duration 300
```

Wartość `--duration 0` oznacza pracę bez limitu czasu. Komenda dla 1000 odczytów/s jest przykładem eksperymentu i nie jest domyślnym trybem projektu. Konfiguracja producera używa potwierdzeń `acks="all"` oraz klucza `sensor_id`.

### 4.3. Apache Kafka

Kafka pełni rolę bufora i źródła dla przetwarzania strumieniowego. Oba tematy `sensor-data` i `sensor-processed` są tworzone z 4 partycjami i współczynnikiem replikacji 1.

W trybie jednowęzłowym KRaft wszystkie dane replikowane są lokalnie w ramach tego jednego węzła. Dla przesyłania 1000 i 15000 odczytów na sekundę oznacza to, że ograniczenia mogą być obserwowane na maszynie kontrolnej i w sieci, a nie rozdzielane pomiędzy replikami brokera.

Klucz `sensor_id` kieruje rekordy tego samego czujnika do tej samej partycji przy standardowym partitionowaniu według klucza. Nie oznacza to automatycznie izolacji jednego czujnika na jednej równoległej instancji: przypisanie partycji do subtasków źródła zależy od modelu przydziału Flinka i liczby subtasków.

### 4.4. Apache Flink

Job Flinka działa jako:

```text
Kafka topic sensor-data
  -> KafkaSource
  -> parser i walidacja
  -> keyBy(sensor_id)
  -> agregacja per sensor
  -> KafkaSink
```

Domyślny parallelism ustawiony dla klasy Flink to 2. Każdy z dwóch TaskManagerów ma skonfigurowane 4 Task Sloty i 3 GB pamięci procesowej. Kontroler ma Flink JobManager z procesem o 1600 MB.

Wartości te pochodzą z konfiguracji Docker Compose i nie powinny być interpretowane jako pełne wykorzystanie 8 slotów przez każdy operator. Slot może współdzielić prace operatorów, a rzeczywiste przydzielenie zależy od grafu wykonania.

### 4.5. Kafka UI

Kafka UI działa na control node i jest wystawione na port 8080. Można z niego obserwować klastry, tematy i rekordy oraz diagnostykować liczbę wiadomości i partycji. Jest to narzędzie administracyjne; nie stanowi części ścieżki przetwarzania danych.

**PLACEHOLDER: ZRZUT EKRANU 1 – Kafka UI. Ekran listy tematów z tematami `sensor-data` i `sensor-processed` oraz liczbą partycji.**

### 4.6. Prometheus i Grafana

Prometheus działa na control node i obserwuje:

- trzy endpointy Flink Prometheus Reporter: port 9250,
- trzy endpointy Node Exporter: port 9100.

Node Exporter jest uruchomiony na każdym z trzech hostów i ma dostępny port 9100. Prometheus udostępnia UI na porcie 9090. Grafana korzysta z lokalnego datasource `http://127.0.0.1:9090` i udostępnia UI na porcie 3000.

**TABELA 7 – Monitoring w projekcie.**

| Komponent | Port | Rola |
|---|---:|---|
| Flink Prometheus Reporter | 9250 | metryki JobManager i TaskManagerów |
| Node Exporter | 9100 | metryki CPU, pamięci, sieci i dysku |
| Prometheus | 9090 | zbieranie i zapytania o metryki |
| Grafana | 3000 | prezentacja dashboardu |
| Kafka UI | 8080 | diagnostyka tematy, partycji i rekordów |
| Flink Web UI | 8081 | wykonanie joba, graf i subtaski |

**PLACEHOLDER: ZRZUT EKRANU 2 – Flink Web UI. Graf execution i podział subtasków dla wybranej wartości parallelism.**

**PLACEHOLDER: ZRZUT EKRANU 3 – Dashboard Grafana. Widok sekcji Data Processing, Load Distribution i Hardware Monitoring podczas rzeczywistego eksperymentu.**

### 4.7. Docker Compose

Docker Compose uruchamia niezależne zestawy serwisów na kontrolerze i dwóch węzłach:

- `docker/latte-panda/docker-compose.yml`,
- `docker/hp-t620-1/docker-compose.yml`,
- `docker/hp-t620-2/docker-compose.yml`.

Każdy plik definiuje zmienne środowiskowe przez osobny `.env`. Control node używa `CONTROL_NODE_IP`, TaskManagery używają `CONTROL_NODE_IP` i `TASKMANAGER_IP`, a Grafana pobiera dodatkowo `GRAFANA_ADMIN_USER` i `GRAFANA_ADMIN_PASSWORD`.

Poniższe polecenia są zgodne z aktualną konfiguracją dokumentacji:

```bash
cd docker/latte-panda
docker compose --env-file .env up -d

cd docker/hp-t620-1
docker compose --env-file .env up -d

cd docker/hp-t620-2
docker compose --env-file .env up -d
```

Zmiany IP muszą być zachowane we wszystkich plikach `.env` i konfiguracjach promiennika oraz źródła Kafki.

---

## 5. Implementacja przetwarzania danych w Apache Flink

### 5.1. Klasa główna joba

Klasa `pl.demo.flink.SensorStreamJob` zawiera metodę `main` i jest ustawiona jako główna klasa w Maven Shade Plugin. Job odczytuje trzy ustawienia środowiskowe:

- `KAFKA_BOOTSTRAP_SERVERS`,
- `KAFKA_INPUT_TOPIC`,
- `KAFKA_OUTPUT_TOPIC`.

Dla każdego braku zmiennej klasa joba ma wartości domyślne `192.168.0.100:9092`, `sensor-data` i `sensor-processed`. Dla właściwej instalacji należy podać jej control node przez zmienną `KAFKA_BOOTSTRAP_SERVERS`. Identyfikator grupy konsumenckiej jest stały i wynosi `flink-iot-demo`.

```java
final String bootstrapServers = System.getenv()
        .getOrDefault("KAFKA_BOOTSTRAP_SERVERS",
                      "192.168.0.100:9092");
final String inputTopic = System.getenv()
        .getOrDefault("KAFKA_INPUT_TOPIC", "sensor-data");
final String outputTopic = System.getenv()
        .getOrDefault("KAFKA_OUTPUT_TOPIC",
                      "sensor-processed");
```

Job uruchamia:

- checkpoint co 10 sekund,
- minimalną przerwę pomiędzy checkpointami 5 sekund,
- czytanie committed offsets; jeśli nie ma commitu, start od earliest,
- zapis commitu offsetów Kafki przy checkpointach,
- delivery guarantee `AT_LEAST_ONCE` po stronie KafkaSink.

### 5.2. Model `SensorEvent`

`SensorEvent` jest rekordem Java i reprezentuje wejściowy pomiar. Adnotacje Jacksona mapują pola JSON z nazwami zawierającymi podkreślenia na pola Java:

```java
public record SensorEvent(
    @JsonProperty("sensor_id") String sensorId,
    @JsonProperty("building_id") String buildingId,
    @JsonProperty("room_id") String roomId,
    @JsonProperty("timestamp") String timestamp,
    double temperature,
    double humidity,
    double pressure
) implements Serializable {}
```

Rekord jest typem danych przekazywanym pomiędzy parserem, `keyBy` i procesorem agregującym.

### 5.3. `KafkaSource` i deserializacja

Źródło jest budowane przy użyciu buildera `KafkaSource<String>`:

```java
KafkaSource.<String>builder()
    .setBootstrapServers(bootstrapServers)
    .setTopics(inputTopic)
    .setGroupId("flink-iot-demo")
    .setStartingOffsets(
        OffsetsInitializer.committedOffsets(
            OffsetResetStrategy.EARLIEST))
    .setProperty("commit.offsets.on.checkpoint", "true")
    .setValueOnlyDeserializer(new SimpleStringSchema())
    .build();
```

Nie wykonuje to od razu mapowania JSON. Surowy JSON trafia do `SensorEventParser`, który korzysta z `JsonSerde.fromString(...)`. `JsonSerde` używa Jackson `ObjectMapper` z wyłączoną informacją o nieznanych polach.

### 5.4. Walidacja danych

`SensorEventParser` implementuje `FlatMapFunction<String, SensorEvent>`. Prawidłowy rekord musi mieć niepuste pola `sensor_id`, `building_id`, `room_id` i `timestamp`.

Wykonywane są również zakresy:

- temperatura od -50 do 80,
- wilgotność od 0 do 100,
- ciśnienie od 300 do 1200.

Niepoprawny JSON lub rekord poza zakresem jest pomijany i rejestrowany jako ostrzeżenie. Walidacja nie usuwa duplikatów, nie sprawdza zgodności znacznika czasu i nie przewiduje opóźnionych zdarzeń.

### 5.5. Transformacja i `keyBy`

Strumień surowych tekstów jest przekształcany w strumień obiektów:

```java
DataStream<String> rawEvents = env.fromSource(
    source,
    WatermarkStrategy.noWatermarks(),
    "kafka-sensor-source");

DataStream<SensorEvent> parsedEvents = rawEvents
    .flatMap(new SensorEventParser())
    .name("parse-and-validate-events");

DataStream<ProcessedSensorEvent> processedEvents =
    parsedEvents
        .keyBy(SensorEvent::sensorId)
        .process(new SensorEventAggregator())
        .name("stateful-sensor-aggregation");
```

`keyBy(SensorEvent::sensorId)` wyznacza jedną partycję klucza dla identyfikatora czujnika. Wszystkie rekordy tego samego `sensor_id` trafiają do tego samego subtasku kluczowanego operatora w ramach bieżącej konfiguracji Flinka. Oznacza to, że stan temperatury danego czujnika nie jest dzielony pomiędzy kilka subtasków tego operatora.

Rozdzielenie nie gwarantuje równych obciążeń. Jeśli jeden czujnik produkuje znacznie więcej rekordów, odpowiadający mu klucz może tworzyć wąskie gardło.

### 5.6. `KeyedProcessFunction` i stan

`SensorEventAggregator` tworzy w metodzie `open` dwa stany:

- `ListStateDescriptor<>("recent-temperatures", Double.class)`,
- `ValueStateDescriptor<>("temperature-window-sum", Double.class)`.

Dla każdego klucza operator:

1. odczytuje wcześniejsze do 20 temperatur,
2. dodaje bieżącą temperaturę,
3. usuwa najstarszą temperaturę, gdy przekroczony zostanie limit 20,
4. aktualizuje sumę i listę,
5. dzieli sumę przez liczbę przechowywanych temperatur,
6. oznacza anomalię, gdy bieżąca temperatura przekracza 30°C.

Wartość średnia jest średnią kroczącą po ostatnich 20 pomiarach tego czujnika. Jest to stanowy mechanizm 20-elementowego okna liczonego ręcznie przez klasę, a nie API okien czasowych Flinka.

Opis anomalii w wyniku to stały tekst `Temperature above 30C`. Gdy anomalii nie ma, pole zawiera pusty łańcuch.

### 5.7. Model `ProcessedSensorEvent`

Model wyjściowy rozszerza informacje wejściowe o dwa pola:

```java
public record ProcessedSensorEvent(
    @JsonProperty("sensor_id") String sensorId,
    @JsonProperty("building_id") String buildingId,
    @JsonProperty("room_id") String roomId,
    @JsonProperty("timestamp") String timestamp,
    double temperature,
    double humidity,
    double pressure,
    @JsonProperty("average_temperature")
    double averageTemperature,
    boolean anomaly,
    @JsonProperty("anomaly_description")
    String anomalyDescription
) implements Serializable {}
```

Wartości wejściowe są kopiowane do wyniku. Dwa nowe pola przedstawiają średnią kroczącą i wynik prostego progu temperatury.

### 5.8. `KafkaSink` i zapis wyników

Sink jest zbudowany z:

- `setBootstrapServers(bootstrapServers)`,
- tematu wyjściowego,
- `SensorIdKeySerializationSchema`,
- `ProcessedSensorEventSerializationSchema`,
- delivery guarantee `AT_LEAST_ONCE`.

Klucz rekordów jest zakodowany jako UTF-8 wartość `sensor_id`. Wartość jest serializowana przez Jackson do JSON. Dokumentacja nie potwierdza dokładnie-once end-to-end: Flink używa `AT_LEAST_ONCE`, a sama konfiguracja commitu offsetów i checkpointów nie jest równoważna implementacji transakcyjnego exact-once do Kafki.

**PLACEHOLDER: RYSUNEK 4 – Graf wykonania joba. Graf z `kafka-sensor-source`, `parse-and-validate-events`, `stateful-sensor-aggregation` i `kafka-sensor-sink`; podzielić według rzeczywistych subtasków i slotów.**

---

## 6. Eksperymenty i analiza wyników

### 6.1. Metodyka eksperymentów

Celem eksperymentów jest zbadanie wpływu parallelismu na przetwarzanie danych oraz wykorzystanie zasobów klastra. Każdy wariant powinien być powtarzany co najmniej trzykrotnie, jeśli to możliwe, i odczytany po stabilizacji generatora i joba. Czas nagrzania, trwałość metryki i błędy powinny być osobno opisane.

#### Eksperyment A – streaming 1000 odczytów/s

**TABELA 8 – Plan eksperymentu A.**

| Scenariusz | Parallelism |
|---|---:|
| A1 | 1 |
| A2 | 2 |
| A3 | 4 |

Najpierw uruchamiany jest job Flinka, następnie generator z docelowym tempem 1000 odczytów na sekundę. Dane są przetwarzane online i stopniowo przesyłane do tematu wyjściowego.

#### Eksperyment B – streaming 15000 odczytów/s

**TABELA 9 – Plan eksperymentu B.**

| Scenariusz | Parallelism |
|---|---:|
| B1 | 1 |
| B2 | 2 |
| B3 | 4 |

Pierwszym krokiem jest uruchomienie joba, następnie generator z tempem 15000 odczytów na sekundę. Oczywistym celem porównania jest określenie, czy większa część obciążenia zostanie rozłożona i czy pojawia się backpressure lub ograniczenie Kafki.

#### Eksperyment C – dane zgromadzone w Kafce

W eksperymencie C generator zapisuje około 9 000 000 odczytów do Kafki przed uruchomieniem joba Flinka. Następnie `KafkaSource` odczytuje wcześniej zgromadzony strumień. Nie jest to osobna implementacja Batch API i nie należy przedstawiać tej sytuacji jako Batch Job.

**TABELA 10 – Plan eksperymentu C.**

| Scenariusz | Parallelism | Kolejność |
|---|---:|---|
| C1 | 1 | najpierw 9 mln rekordów do Kafki, potem start joba |
| C2 | 2 | najpierw 9 mln rekordów do Kafki, potem start joba |

Scenariusz C może ujawnić wpływ backlogu Kafki i szybkości odczytu, ale wynik zależy od dostępnego miejsca na dysku, zastosowanego retencji i rzeczywistych warunków partycji.

### 6.2. Metryki

**TABELA 11 – Metryki eksperymentów.**

| Metryka | Znaczenie |
|---|---|
| Records In/s | liczba rekordów dostarczanych do operatora wejściowego w jednostce czasu |
| Records Out/s | liczba rekordów emitowanych przez operatory lub sink |
| CPU Usage | wykorzystanie procesora przez TaskManagery i całe hosty |
| Busy Time | procent czasu, w którym subtaski są zajęte przetwarzaniem |
| Backpressure | presja przepływu wskazująca, że subtask sinkowego lub downstream nie nadążają |
| pamięć JVM | heap i zużycie pamięci przez Flink |
| sloty | dostępne i zajęte Task Sloty |
| wykorzystanie CPU i pamięci hostów | obserwacja funkcji poszczególnych maszyn |
| czas przetwarzania | czas potrzebny na przetworzenie i wyemitowanie danych, wymagający dokładnego pomiaru |

`Busy Time` i backpressure nie są równoznaczne. Busy Time opisuje poziom zajętości, natomiast backpressure opisuje ograniczenie przepływu w łączeniu subtasków. Obie metryki można interpretować razem, ale nie zastępują pomiarów throughput.

### 6.3. Wyniki eksperymentów

**PLACEHOLDER: TABELA 1 – Wyniki eksperymentu A. Kolumny: Parallelism, średni throughput wejściowy, średni throughput wyjściowy, średnie Busy Time, CPU, pamięć, backpressure, czas trwania, błędy i liczba powtórzeń.**

**PLACEHOLDER: WYKRES 1 – Throughput dla streaming 1000 odczytów/s. Oś X: Parallelism 1/2/4; oś Y: rzeczywisty Records In/s i Records Out/s.**

**PLACEHOLDER: WYKRES 2 – CPU dla streaming 1000 odczytów/s. Pokazać JobManager, oba TaskManagery i ewentualnie Kafka/host.**

**PLACEHOLDER: WYKRES 3 – Udział wykorzystania zasobów TaskManagerów dla 1000 odczytów/s. Pokazać oba węzły osobno.**

**DO UZUPEŁNIENIA: komentarz do eksperymentu A po dostarczeniu wyników.**

**PLACEHOLDER: TABELA 2 – Wyniki eksperymentu B. Kolumny: Parallelism, średni throughput wejściowy, średni throughput wyjściowy, średnie Busy Time, CPU, pamięć, backpressure, czas trwania, błędy i liczba powtórzeń.**

**PLACEHOLDER: WYKRES 4 – Throughput dla streaming 15000 odczytów/s. Oś X: Parallelism 1/2/4; oś Y: rzeczywisty Records In/s i Records Out/s.**

**PLACEHOLDER: WYKRES 5 – CPU dla streaming 15000 odczytów/s. Porównać hosty i procesy.**

**PLACEHOLDER: WYKRES 6 – Zasoby TaskManagerów dla 15000 odczytów/s. Osobne serie dla worker node #1 i worker node #2.**

**DO UZUPEŁNIENIA: komentarz do eksperymentu B po dostarczeniu wyników.**

**PLACEHOLDER: TABELA 3 – Wyniki eksperymentu C dla około 9 000 000 rekordów. Kolumny: Parallelism, czas odczytu, Records In/s, Records Out/s, backlog Kafki, zużycie CPU i pamięci, sloty, backpressure i błędy.**

**PLACEHOLDER: WYKRES 7 – Odczyt z backlogu Kafki. Oś X: czas; oś Y: pozycje lag, Records In/s i Records Out/s dla parallelism 1 i 2.**

**PLACEHOLDER: WYKRES 8 – Porównanie czasu przetwarzania danych zgromadzonych dla parallelism 1 i 2.**

**DO UZUPEŁNIENIA: rzeczywisty czas przetwarzania dla eksperymentu C.**

**DO UZUPEŁNIENIA: komentarz do różnic między streamingiem i odczytem danych zgromadzonych.**

**TABELA 12 – Zbiorcze porównanie wariantów do uzupełnienia.**

| Wariant | Parallelism | Tempo wejściowe | Throughput wejściowy | Throughput wyjściowy | Średni CPU | Backpressure | Czas wykonania |
|---|---:|---:|---:|---:|---:|---:|---:|
| A1 | 1 | 1000 odczytów/s | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] |
| A2 | 2 | 1000 odczytów/s | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] |
| A3 | 4 | 1000 odczytów/s | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] |
| B1 | 1 | 15000 odczytów/s | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] |
| B2 | 2 | 15000 odczytów/s | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] |
| B3 | 4 | 15000 odczytów/s | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] |
| C1 | 1 | backlog około 9 mln | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] |
| C2 | 2 | backlog około 9 mln | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] | [DO UZUPEŁNIENIA] |

### 6.4. Analiza wyników

Poniższe pytania stanowią strukturę analizy i nie mają przyjętej odpowiedzi przed wykonaniem pomiarów:

1. Jak zmiana `parallelism` wpłynęła na throughput wejściowy i wyjściowy?
2. Czy wzrost wartości parallelism poprawił wydajność w każdym scenariuszu?
3. Jak zmieniło się obciążenie CPU na poszczególnych hostach?
4. Czy obciążenie było równomiernie rozłożone pomiędzy TaskManagery?
5. Czy pojawił się znaczący backpressure i na którym operatorze?
6. Czy wzrost obciążenia ujawnił ograniczenie hosta, sieci, partycji Kafki albo subtasków?
7. Jak liczba 4 partycji wpływała na parallelism 1, 2 i 4?
8. Czy przy parallelism 4 subtaski były faktycznie rozłożone na oba TaskManagery i wykorzystany był rozmiar slotów?
9. Czy przy 15000 odczytach na sekundę job przestał nadążać mimo dostępnych zasobów?
10. Jak różnił się odczyt danych zgromadzonych od ciągłego streamingu?
11. Czy lag Kafki malał, stabilizował się albo stale rósł?
12. Czy różnice czasowe zależały od obciążenia CPU, a nie tylko od wartości parallelism?

W interpretacji należy uwzględnić, że tylko cztery partycje tematu wejściowego określają maksymalny efektywny przydział równoległego czytania źródła w prostym partition assignment. Wartość parallelism 4 może obejmować większą liczbę subtasków innych operatorów, ale nie może automatycznie zwiększyć liczby źródeł ponad liczbę partycji. To ograniczenie należy obserwować w grafie wykonania i metrykach Kafki.

**DO UZUPEŁNIENIA: wykładnia wyników po dostarczeniu pomiarów.**

---

## 7. Podsumowanie i wnioski

Projekt demonstracyjny pokazuje pełną ścieżkę przetwarzania strumieniowego: generator publikuje dane do Kafki, Flink odczytuje rekordy, wykonuje walidację i kluczową agregację stanu, a wynik trafia do drugiego tematu Kafki. Monitoring pozwala łączyć metryki przepływu z obciążeniem CPU i pamięci.

Kluczową implementacją jest 20-elementowa średnia krocząca per `sensor_id`, a nie Event Time, okna czasowe ani operacje batch. Każdy czujnik ma osobny stan przechowywany przez `KeyedProcessFunction`, co ilustruje, dlaczego `keyBy` jest istotny dla poprawnego rozdzielenia stanu.

**DO UZUPEŁNIENIA: rzeczywisty wpływ równoległości na throughput po wykonaniu eksperymentów A i B.**

**DO UZUPEŁNIENIA: rzeczywisty wpływ CPU i backpressure po wykonaniu eksperymentów A i B.**

**DO UZUPEŁNIENIA: porównanie przetwarzania streamingu i danych zgromadzonych po wykonaniu eksperymentu C.**

### Możliwe kierunki rozwoju

Następujące elementy są możliwymi kierunkami rozwoju i nie są obecnie zaimplementowane:

- Event Time i znacznik czasu z pola `timestamp`,
- operacje okienkowe oparte na zdarzeniach lub czasie przetwarzania,
- obsługa opóźnionych rekordów przez wodowane okna,
- dokładniejsze pomiary end-to-end latency,
- dokładniejsze testy obciążenia i powtórzenia eksperymentów,
- środowisko z większą liczbą węzłów i większą redundancją Kafki,
- bardziej zaawansowane testy walidacji i jakości danych,
- metryki bardziej szczegółowego rozdzielenia obciążenia po partycji i kluczu.

---

## 8. Materiały graficzne i ich opisy

**PLACEHOLDER: RYSUNEK 1 – Architektura środowiska demonstracyjnego. Trzy fizyczne komputery, sieć LAN, kontenery Kafki i Flinka, worker node'y oraz monitorowanie.**

**PLACEHOLDER: RYSUNEK 2 – Widok instalacji fizycznej. Rzeczywiste podłączenia, modele urządzeń i topologia sieci.**

**PLACEHOLDER: RYSUNEK 3 – Przepływ danych. Źródło Python, `sensor-data`, `KafkaSource`, transformacje, `KafkaSink` i `sensor-processed`.**

**PLACEHOLDER: RYSUNEK 4 – Graf wykonania joba z Flink Web UI. Subtaski parsera, agregacji i sinka przy faktycznym parallelism.**

**PLACEHOLDER: ZRZUT EKRANU 1 – Kafka UI. Tematy i partycje.**

**PLACEHOLDER: ZRZUT EKRANU 2 – Flink Web UI. Dashboard joba i wykres w czasie.**

**PLACEHOLDER: ZRZUT EKRANU 3 – Grafana. Data Processing i Load Distribution.**

**PLACEHOLDER: ZRZUT EKRANU 4 – Grafana. Hardware Monitoring dla wszystkich hostów.**

**PLACEHOLDER: TABELA 1 – Wyniki eksperymentu A.**

**PLACEHOLDER: TABELA 2 – Wyniki eksperymentu B.**

**PLACEHOLDER: TABELA 3 – Wyniki eksperymentu C.**

**PLACEHOLDER: WYKRES 1 – Throughput eksperymentu A.**

**PLACEHOLDER: WYKRES 2 – Wykorzystanie CPU eksperymentu A.**

**PLACEHOLDER: WYKRES 3 – Zasoby TaskManagerów eksperymentu A.**

**PLACEHOLDER: WYKRES 4 – Throughput eksperymentu B.**

**PLACEHOLDER: WYKRES 5 – Wykorzystanie CPU eksperymentu B.**

**PLACEHOLDER: WYKRES 6 – Zasoby TaskManagerów eksperymentu B.**

**PLACEHOLDER: WYKRES 7 – Lag i throughput eksperymentu C.**

**PLACEHOLDER: WYKRES 8 – Czas przetwarzania backlogu eksperymentu C.**

---

## 9. Źródła i dokumentacja

Odnośniki poniżej opisują ogólną dokumentację Apache Flink; artykuł opisuje projekt w wersji 2.3.1, którą deklarują Maven i obrazy Docker Compose.

### Dokumentacja Apache Flink

- [Apache Flink — dokumentacja główna](https://nightlies.apache.org/flink/flink-docs-master/)
- [Flink DataStream API](https://nightlies.apache.org/flink/flink-docs-master/docs/dev/datastream/overview/)
- [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-master/docs/deployment/overview/)
- [Flink Kafka Connector](https://nightlies.apache.org/flink/flink-docs-master/docs/connectors/datastream/kafka/)
- [Flink State and Fault Tolerance](https://nightlies.apache.org/flink/flink-docs-master/docs/dev/datastream/fault-tolerance/state/)
- [Flink Checkpoints](https://nightlies.apache.org/flink/flink-docs-master/docs/dev/datastream/fault-tolerance/checkpointing/)
- [Flink Parallelism](https://nightlies.apache.org/flink/flink-docs-master/docs/dev/datastream/execution/parallel_execution/)

### Dokumentacja pozostałych technologii

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [Apache Kafka KRaft overview](https://kafka.apache.org/documentation/#kraft)
- [Prometheus documentation](https://prometheus.io/docs/)
- [Grafana documentation](https://grafana.com/docs/grafana/latest/)
- [Kafka UI GitHub repository](https://github.com/provectus/kafka-ui)

Odwołania do oficjalnej dokumentacji opisują ogólne modele i mechanizmy Apache Flink. Funkcjonalności konkretnego projektu są opisane w poprzednich rozdziałach na podstawie źródeł Java i konfiguracji Docker.

---

## 10. Lista informacji do uzupełnienia przez autora

Wartości do potwierdzenia przed ostatecznym opublikowaniem artykułu:

1. rzeczywiste nazwy i identyfikatory hostów,
2. rzeczywiste parametry sieciowe i przepustowość LAN,
3. liczba powtórzeń i długość każdego eksperymentu,
4. metoda pomiaru end-to-end latency,
5. wynikowe throughput, CPU, Busy Time i backpressure,
6. wykorzystanie slotów i rzeczywiste rozmieszczenie subtasków,
7. rzeczywiste czasy przetwarzania backlogu,
8. zrzuty ekranu Kafki, Flink Web UI i Grafany,
9. wykresy throughput i wykorzystania zasobów,
10. wyniki porównania streaming i danych zgromadzonych.
