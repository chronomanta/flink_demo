# Apache Flink w praktyce – przetwarzanie strumieniowe i analiza skalowalności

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

Przetwarzanie równoległe i rozproszone pozwala zwiększać przepustowość oraz skalować system wraz ze wzrostem ilości danych. Wiąże się jednak z większą złożonością, kosztami komunikacji sieciowej i trudniejszą diagnostyką.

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

Stan jest ściśle związany z odpornością na awarie: checkpointing i mechanizmy odtwarzania pozwalają wznowić obliczenia od ostatniego poprawnie zakończonego checkpointu.

### 2.6. Processing Time i Event Time

**Processing Time** to czas maszyny przetwarzającej rekord.
**Event Time** to czas samego zdarzenia, zwykle zapisany w danych.

W zadaniach strumieniowych rozróżnienie to jest kluczowe, ponieważ wpływa na semantykę okien, obsługę opóźnionych danych i interpretację wyników. Do pracy z Event Time wykorzystuje się watermarki, które sygnalizują postęp czasu zdarzeń.

---

## 3. Projekt demonstracyjny – założenia i środowisko

### 3.1. Cel projektu

Projekt ma demonstracyjnie pokazać przetwarzanie danych z czujników IoT w czasie rzeczywistym. Apache Kafka przechowuje dane wejściowe i wyniki przetwarzania. Apache Flink odczytuje rekordy, waliduje je i agreguje według identyfikatora czujnika. Prometheus i Grafana są również wykorzystywane do prezentacji metryk i wizualizacji obciążenia systemu.

Kod źródłowy projektu demonstracyjnego, konfiguracja środowiska i instrukcja uruchomienia są dostępne w repozytorium [chronomanta/flink_demo](https://github.com/chronomanta/flink_demo).

Celem eksperymentu jest obserwacja:

- równoległego wykonywania operatorów,
- rozmieszczenia subtasków pomiędzy TaskManagerami,
- zmian throughput,
- obciążenia CPU i pamięci,
- backpressure,

### 3.2. Sprzęt

**Sprzęt użyty w eksperymencie**

| Urządzenie | Procesor | RAM | Rola |
|---|---|---:|---|
| LattePanda Sigma | Intel Core i5-1340P | 32 GB | Kafka, Flink JobManager, generator, monitoring |
| HP t620 #1 | AMD GX-415GA | 12 GB | Flink TaskManager |
| HP t620 #2 | AMD GX-415GA | 12 GB | Flink TaskManager |

**Przykładowa konfiguracja adresów IP.**

| Rola | Przykładowy adres |
|---|---|
| Kafka, Flink JobManager i monitoring | `192.168.0.100` |
| TaskManager #1 | `192.168.0.101` |
| TaskManager #2 | `192.168.0.102` |

Adresy `.100/.101/.102` są przykładowe. W każdej instalacji należy zastąpić je adresami odpowiadającymi fizycznym hostom i skonfigurować je w plikach `.env`, ustawieniach Prometheusa oraz parametrach generatora i joba.

### 3.3. Oprogramowanie

**Wdrożenie serwisów.**

| Komputer | Kontenery i usługi |
|---|---|
| LattePanda / control node | Kafka, inicjalizacja tematów, Kafka UI, Flink JobManager, Prometheus, Grafana, Node Exporter |
| HP t620 #1 / worker node #1 | Flink TaskManager, Node Exporter |
| HP t620 #2 / worker node #2 | Flink TaskManager, Node Exporter |

Kontenery są uruchamiane niezależnie na maszynach przez osobne pliki `docker-compose.yml`.

W projekcie użyto następujących wersji podstawowych technologii:

| Technologia | Wersja |
|---|---|
| Java | 17 |
| Apache Flink | 2.3.1 |
| Apache Kafka | 4.4.0 |
| Flink Kafka Connector | 5.1.0-2.3 |

Docker Compose jest skonfigurowany osobno dla trzech hostów.

## 4. Architektura i komponenty projektu

### 4.1. Przepływ danych

```mermaid
flowchart TD
    A["Python Generator"] -->|"Key: sensor_id<br/>Value: JSON"| B["Kafka Topic: sensor-data"]
    B --> C["Flink KafkaSource<br/>(kafka-sensor-source)"]
    C --> D["SensorEventParser<br/>(parse-and-validate-events)"]
    D --> E["keyBy(sensor_id)"]
    E --> F["SensorEventAggregator<br/>(stateful-sensor-aggregation)"]
    F --> G["KafkaSink<br/>(kafka-sensor-sink)"]
    G --> H["Kafka Topic: sensor-processed"]
    H --> I["Consumers / Results Analysis"]

    classDef kafka fill:#f5a623,stroke:#b87500,color:#222
    classDef flink fill:#e3f2fd,stroke:#1976d2,color:#123
    classDef external fill:#e8f5e9,stroke:#388e3c,color:#123

    class B,H kafka
    class C,D,E,F,G flink
    class A,I external
```

### 4.2. Generator danych

Generator służy do symulacji danych z czujników IoT. Jest napisany w Pythonie i publikuje rekordy JSON do tematu `sensor-data` w Kafce.

Przykładowy odczyt czujnika wygenerowany przez aplikację (JSON):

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

### 4.3. Apache Kafka

Kafka pełni rolę bufora i źródła dla przetwarzania strumieniowego. Oba topiki `sensor-data` i `sensor-processed` są tworzone z 4 partycjami i współczynnikiem replikacji 1.

Cztery partycje umożliwiają równoległość odczytu i zapisów z partycjonowaniem przez klucz `sensor_id`. Dzięki temu rekordy tego samego czujnika trafiają do tej samej partycji i, w sposób logiczny, do tego samego kontekstu stanu w przetwarzaniu kluczowanym. Liczba partycji nie narzuca natomiast identycznej liczby subtasków na pozostałych operatorach pipeline’u.

W jednowęzłowej konfiguracji Kafki KRaft wszystkie partycje przechowywane są na jednym brokerze, a współczynnik replikacji równy 1 oznacza brak dodatkowych kopii danych. Takie rozwiązanie upraszcza konfigurację demonstracyjną, ale nie zapewnia odporności na awarię brokera. Przy dużej ilości danych ograniczeniem może być również wydajność dysku, CPU i interfejsu sieciowego maszyny, na której działa Kafka.

### 4.4. Apache Flink

Zadaniem joba Flinka jest przekształcenie surowych pomiarów z czujników w dane gotowe do dalszej analizy.

W praktyce oznacza to cztery kroki:

1. odebranie zdarzeń pomiarowych z topiku `sensor-data`,
2. odfiltrowanie rekordów błędnych lub niekompletnych,
3. obliczenie wartości pochodnych dla każdego czujnika (m.in. średniej temperatury) i oznaczenie prostych anomalii,
4. zapis przetworzonych rekordów do topiku `sensor-processed`.

Strumień wyjściowy zawiera dane pomiarowe uzupełnione o średnią temperaturę i oznaczenia anomalii. Może być wykorzystywany przez kolejne komponenty analityczne, dashboardy lub systemy alarmowe.

### 4.5. Komponenty monitoringu i obserwowalności

Kafka UI, Prometheus, Grafana, Node Exporter i Flink Web UI pełnią w tym projekcie rolę **warstwy obserwowalności**. Służą do czytelnego pokazania zachowania pipeline’u, rozkładu obciążenia i metryk wykonania.

Te komponenty **nie są wymagane do samego działania podstawowego przepływu danych** (`generator -> Kafka -> Flink -> Kafka`). Są natomiast bardzo przydatne dydaktycznie i analitycznie, bo umożliwiają:

- podgląd topików i rekordów (Kafka UI),
- obserwację metryk technicznych hostów i procesów (Prometheus + Node Exporter),
- wizualizację trendów i porównanie wariantów eksperymentów (Grafana),
- podgląd grafu wykonania i stanu joba (Flink Web UI).

Sposób uruchamiania tych komponentów i ich szczegółowej weryfikacji został celowo odłożony do dalszej części opracowania.

**Monitoring w projekcie.**

| Komponent | Port | Rola |
|---|---:|---|
| Flink Prometheus Reporter | 9250 | metryki JobManager i TaskManagerów |
| Node Exporter | 9100 | metryki CPU, pamięci, sieci i dysku |
| Prometheus | 9090 | zbieranie metryk |
| Grafana | 3000 | wizualizacja dashboardu |
| Kafka UI | 8080 | diagnostyka topików, partycji i rekordów |
| Flink Web UI | 8081 | wykonanie joba, prezentacja wizualna grafu i subtasków |

### 4.6. Docker Compose

Docker Compose uruchamia niezależne zestawy serwisów na kontrolerze i dwóch węzłach obliczeniowych:

- `docker/control-node/docker-compose.yml`,
- `docker/worker-node-1/docker-compose.yml`,
- `docker/worker-node-2/docker-compose.yml`.

Każdy plik definiuje zmienne środowiskowe przez osobny `.env`. Control node używa `CONTROL_NODE_IP`, TaskManagery używają `CONTROL_NODE_IP` i `TASKMANAGER_IP`, a Grafana pobiera dodatkowo `GRAFANA_ADMIN_USER` i `GRAFANA_ADMIN_PASSWORD`.

Szczegółowy sposób uruchomienia komponentów i ich weryfikacji znajduje się w dalszej części opracowania.

---

## 5. Implementacja przetwarzania danych w Apache Flink

### 5.1. Klasa główna joba

Klasa `pl.demo.flink.SensorStreamJob` zawiera metodę `main` i jest ustawiona jako główna klasa w Maven Shade Plugin. Job odczytuje trzy ustawienia środowiskowe:

- `KAFKA_BOOTSTRAP_SERVERS`,
- `KAFKA_INPUT_TOPIC`,
- `KAFKA_OUTPUT_TOPIC`.

Job jest skonfigurowany do:

- wykonywania checkpointów co 10 sekund,
- zachowania minimalnej przerwy 5 sekund pomiędzy checkpointami,
- rozpoczęcia odczytu od zatwierdzonych offsetów lub od najwcześniejszego offsetu, jeśli zatwierdzony offset nie jest dostępny,
- zatwierdzania offsetów Kafki w ramach checkpointingu,
- użycia gwarancji dostarczenia `AT_LEAST_ONCE` po stronie KafkaSink.

Checkpointing pozwala odtworzyć stan aplikacji i pozycję odczytu po awarii. Jest to mechanizm związany z odzyskiwaniem, ale nie jest tożsamy z dokładnie jednokrotnym dostarczeniem całego przepływu. Wykorzystanie `AT_LEAST_ONCE` w KafkaSink oznacza, że w określonych sytuacjach rekordy mogą zostać zapisane ponownie, więc wynikowy potok nie zapewnia dokładnie jednokrotnego przetwarzania (exactly-once).

### 5.2. Model

`SensorEvent` reprezentuje wejściowy pomiar, natomiast `ProcessedSensorEvent` zawiera dane po przetworzeniu, uzupełnione o średnią temperaturę i oznaczenie anomalii.

### 5.3. Pipeline DataStream: od danych wejściowych do danych wynikowych

Zamiast skupiania się na pojedynczych liniach kodu, warto potraktować całość pipeline’u jako jeden przepływ logiczny. Można go opisać jako ciąg kroków DataStream:

1. **Source** – job pobiera surowe zdarzenia tekstowe z Kafki (`KafkaSource`) z topiku `sensor-data`.
2. **Transformations** – surowy JSON jest mapowany do modelu `SensorEvent`, a rekordy niepoprawne są odrzucane.
3. **`keyBy(sensor_id)`** – strumień jest partycjonowany logicznie po identyfikatorze czujnika, dzięki czemu wszystkie rekordy o tym samym identyfikatorze trafiają do tej samej grupy kluczy i są przetwarzane z użyciem odpowiadającego im stanu kluczowanego.
4. **Process Function** – dla każdego klucza wykonywane są obliczenia stanu i oznaczanie anomalii.
5. **Sink** – wynikowy model `ProcessedSensorEvent` jest zapisywany do topiku `sensor-processed` przez `KafkaSink`.

`keyBy` jest kluczowy dla dalszego przetwarzania, ponieważ zapewnia osobny kontekst stanu dla każdego `sensor_id`.

Poniżej skrócona mapa klas i odpowiedzialności:

- `flink-job/src/main/java/pl/demo/flink/SensorStreamJob.java` (`pl.demo.flink.SensorStreamJob`) – budowa i uruchomienie całego pipeline’u,
- `flink-job/src/main/java/pl/demo/flink/processing/SensorEventParser.java` (`pl.demo.flink.processing.SensorEventParser`) – parsowanie JSON i walidacja rekordów,
- `flink-job/src/main/java/pl/demo/flink/processing/SensorEventAggregator.java` (`pl.demo.flink.processing.SensorEventAggregator`) – logika stanowa per czujnik,
- `flink-job/src/main/java/pl/demo/flink/processing/SensorIdKeySerializationSchema.java` – serializacja klucza rekordu wyjściowego,
- `flink-job/src/main/java/pl/demo/flink/processing/ProcessedSensorEventSerializationSchema.java` – serializacja wartości rekordu wyjściowego,
- `flink-job/src/main/java/pl/demo/flink/utils/JsonSerde.java` – wspólna serializacja/deserializacja JSON,
- `flink-job/src/main/java/pl/demo/flink/model/SensorEvent.java` i `flink-job/src/main/java/pl/demo/flink/model/ProcessedSensorEvent.java` – modele wejścia i wyjścia.

### 5.4. `SensorEventAggregator` – kluczowa logika przetwarzania

`SensorEventAggregator` jest centralnym elementem logiki przetwarzania. Jako `KeyedProcessFunction` utrzymuje osobny stan dla każdego `sensor_id`. Odpowiada za przechowywanie 20 ostatnich pomiarów temperatury, obliczanie ich średniej kroczącej (SMA) oraz oznaczanie anomalii, gdy bieżąca temperatura przekracza 30°C.

Jest to SMA (Simple Moving Average) liczone osobno dla każdego `sensor_id` z okna ostatnich 20 pomiarów, a nie z okna czasowego. Jeśli czujnik publikuje jeden pomiar na sekundę, okno obejmuje około 20 sekund; przy pomiarze raz na minutę obejmuje około 20 minut. Suma temperatur jest aktualizowana inkrementalnie, dzięki czemu samo obliczenie średniej nie wymaga ponownego sumowania całego okna.

Każdy nowy rekord aktualizuje stan danego czujnika i od razu generuje rekord wynikowy:

```java
window.addLast(currentTemperature);
windowSum += currentTemperature;

if (window.size() > SMA_WINDOW_SIZE) {
    windowSum -= window.removeFirst();
}

recentTemperaturesState.update(new ArrayList<>(window));
windowTemperatureSumState.update(windowSum);

final double averageTemperature = windowSum / window.size();
```

Kod nie wykorzystuje Event Time ani watermarków. Znacznik czasu zawarty w rekordzie jest danymi zdarzenia, a nie podstawą automatycznego przełączania joba na semantykę Event Time.

Przykład pokazuje przetwarzanie stanowe per klucz (`keyed state`), w którym wynik zależy również od wcześniejszych zdarzeń przypisanych do danego czujnika.

---

## 6. Środowisko testowe – weryfikacja i monitoring

Infrastrukturę demonstracyjną uruchamia się za pomocą osobnych konfiguracji Docker Compose na każdym hoście. Przed uruchomieniem należy zweryfikować poprawność adresów w sieci. Po uruchomieniu dostępne są interfejsy zarządzania i monitoringu:

![Kafka UI po uruchomieniu infrastruktury](assets/kafka_ui.png)

**Kafka UI po starcie infrastruktury (przed uruchomieniem joba Flinka).**  
Widoczna jest lista topików `sensor-data` i `sensor-processed`. Oba topiki mają po 4 partycje i współczynnik replikacji 1, co potwierdza poprawne utworzenie warstwy wejścia/wyjścia dla pipeline’u.

![Flink Web UI po uruchomieniu klastra](assets/flink_ui.png)

**Flink Web UI po starcie klastra (przed uruchomieniem joba).**  
Dashboard pokazuje aktywne zasoby klastra: 2 TaskManagery i łącznie 8 dostępnych slotów. Liczba uruchomionych aplikacji wynosi 0, co jest oczekiwane na etapie samego uruchomienia infrastruktury.

![Grafana – sekcje Data Processing i Load Distribution przed startem joba](assets/grafana_init_data.png)

**Grafana (część 1): Data Processing i Load Distribution przed startem joba.**  
Panele sekcji A i B pokazują stan `No data`, co jest zgodne z momentem wykonania zrzutu: infrastruktura działa, ale job Flinka i generator danych nie zostały jeszcze uruchomione. Jednocześnie panel slotów wskazuje 8 slotów dostępnych i 0 zajętych.

![Grafana – sekcja Hardware Monitoring po uruchomieniu infrastruktury](assets/grafana_init_hardware.png)

**Grafana (część 2): Hardware Monitoring po uruchomieniu infrastruktury.**  
Widzimy bazowe obciążenie CPU, RAM, sieci i dysku przed uruchomieniem joba, czyli punkt odniesienia do późniejszych eksperymentów.

Po uruchomieniu infrastruktury należy przesłać plik JAR joba Flinka, przesłać job do wykonania i uruchomić generator danych:

![Przesłanie pliku JAR do Flink Web UI](assets/flink_upload_jar.png)

**Przesyłanie pliku JAR joba w Flink Web UI.**  
Na tym etapie plik `flink-job.jar` jest dodawany do Flink Web UI i może zostać użyty do uruchomienia joba.

![Uruchomienie joba w Flink Web UI](assets/flink_submit_job.png)

**Przesyłanie joba przez Flink Web UI.**  
Po wskazaniu przesłanego pliku JAR i skonfigurowaniu parametrów job zostaje przesłany do klastra i rozpoczyna przetwarzanie danych.

![Uruchomienie generatora danych](assets/run_generator.png)

**Uruchomienie generatora.**  
Generator Python publikuje odczyty czujników do tematu wejściowego Kafki i rozpoczyna dostarczanie danych do uruchomionego pipeline’u Flinka.

---

## 7. Eksperymenty i analiza wyników

### 7.1. Metodyka eksperymentów

Eksperymenty mają pokazać, jak Flink rozkłada obliczenia między węzły i jak wpływa to na ich obciążenie. Nie są kontrolowanymi benchmarkami laboratoryjnymi, lecz porównaniem scenariuszy uruchamianych w tej samej infrastrukturze.

Każdy scenariusz jest wykonywany jednokrotnie. Dla każdego uruchomienia zbierane są zrzuty z Flink Web UI i Grafany oraz podstawowe metryki (throughput, CPU, backpressure, sloty), tak aby porównać zachowanie pipeline’u między wariantami parallelismu.

### Eksperyment A – streaming 1000 odczytów/s

**Plan eksperymentu A.**

| Scenariusz | Parallelism |
|---|---:|
| A1 | 1 |
| A2 | 2 |

Najpierw uruchamiany jest job Flinka, następnie generator z docelowym tempem 1000 odczytów na sekundę. Dane są przetwarzane online i stopniowo przesyłane do tematu wyjściowego.

### Eksperyment B – streaming 15000 odczytów/s

**Plan eksperymentu B.**

| Scenariusz | Parallelism |
|---|---:|
| B1 | 1 |
| B2 | 2 |
| B3 | 4 |

Pierwszym krokiem jest uruchomienie joba, następnie generator z tempem 15000 odczytów na sekundę. Celem jest sprawdzenie, jak zmiana `parallelism` wpływa na rozkład obciążenia oraz czy pojawia się backpressure lub ograniczenie po stronie Kafki.

### Eksperyment C – przetwarzanie zaległości w Kafce

W eksperymencie C generator zapisuje około 9 000 000 odczytów do Kafki przed uruchomieniem joba Flinka. Następnie `KafkaSource` odczytuje wcześniej zgromadzony strumień. Nie jest to osobna implementacja Batch API i nie należy przedstawiać tej sytuacji jako Batch Job.

**Plan eksperymentu C.**

| Scenariusz | Parallelism | Kolejność |
|---|---:|---|
| C1 | 1 | najpierw 9 mln rekordów do Kafki, potem start joba |
| C2 | 2 | najpierw 9 mln rekordów do Kafki, potem start joba |
| C3 | 4 | najpierw 9 mln rekordów do Kafki, potem start joba |
| C4 | 8 | najpierw 9 mln rekordów do Kafki, potem start joba |

Scenariusz C może ujawnić wpływ backlogu Kafki i szybkości odczytu, ale wynik zależy od dostępnego miejsca na dysku, zastosowanego retencji i rzeczywistych warunków partycji.

Wariant `parallelism=8` ma charakter diagnostyczny. Cztery partycje wejściowego topiku ograniczają liczbę równoległych subtasków, które mogą jednocześnie pobierać dane ze źródła; nie oznacza to jednak, że wszystkie dalsze operatory muszą mieć równoległość ograniczoną do 4. Przy `parallelism=8` część subtasków źródła może pozostać bez przypisanej partycji, natomiast downstreamowe operatory nadal mogą być wykonywane przez osiem subtasków. Wynik pozwala więc oddzielić skalowanie odczytu ze źródła, skalowanie dalszego przetwarzania i faktyczne wykorzystanie zasobów dwóch TaskManagerów.

### 7.2. Metryki

**Metryki eksperymentów.**

| Metryka | Znaczenie |
|---|---|
| Records In/s i Records Out/s | przepływ danych widoczny w Grafanie oraz stabilność potoku |
| Records In/s per TaskManager | rzeczywisty podział pracy pomiędzy `worker-node-1` i `worker-node-2` |
| Active Subtasks i Cluster Slots | liczba aktywnych subtasków operatorów oraz dostępne lub zajęte sloty klastra |
| CPU Usage [%] per host | wpływ obciążenia na hosty robocze |
| Backpressure i Busy Time | sygnał ograniczeń przepływu i zajętości operatorów |

`Busy Time` i backpressure nie są równoznaczne. Busy Time opisuje poziom zajętości, natomiast backpressure opisuje ograniczenie przepływu w łączeniu subtasków. Obie metryki można interpretować razem, ale nie zastępują pomiarów throughput.

### 7.3. Wyniki eksperymentów

Wyniki, tabele i zrzuty ekranu przedstawiają pomiary wykonane w projekcie demonstracyjnym.

**Zbiorcze porównanie scenariuszy.**

| Wariant | Parallelism | Max Records In/s | Max Records Out/s | Podział pracy między workerami (max Records In/s) | Zajęte sloty | Maks. CPU host [%] |
|---|---:|---:|---:|---|---:|---:|
| A1 | 1 | 1.0K | 1.0K | `worker-1: 1.0K`, `worker-2: 0` | 1 | 38.4 |
| A2 | 2 | 1.0K | 1.0K | `worker-1: 480`, `worker-2: 520` | 2 | 38.0 |
| B1 | 1 | 15.3K | 15.3K | `worker-1: 15.3K`, `worker-2: 0` | 1 | 53.6 |
| B2 | 2 | 15.1K | 15.2K | `worker-1: 7.21K`, `worker-2: 7.91K` | 2 | 51.2 |
| B3 | 4 | 15.0K | 15.0K | `worker-1: 7.82K`, `worker-2: 7.21K` | 4 | 53.4 |
| C1 | 1 | 43.2K | 43.2K | `worker-1: 43.2K`, `worker-2: 0` | 1 | 68.8 |
| C2 | 2 | 69.9K | 69.0K | `worker-1: 37.4K`, `worker-2: 39.3K` | 2 | 65.8 |
| C3 | 4 | 100K | 99.4K | `worker-1: 55.6K`, `worker-2: 52.4K` | 4 | 82.3 |
| C4 | 8 | 106K | 106K | `worker-1: 58.5K`, `worker-2: 56.5K` | 8 | 99.0 |

Wartości maksymalne dla poszczególnych hostów i całego joba są wyznaczane niezależnie, dlatego nie należy ich sumować ani traktować jako pomiarów wykonanych w tej samej chwili. Służą przede wszystkim do porównania skali obciążenia.

**Eksperyment C – maksymalne Records In/s.**

| Parallelism | Maksymalne Records In/s |
|---:|---:|
| 1 | 43.2K |
| 2 | 69.9K |
| 4 | 100K |
| 8 | 106K |

```mermaid
xychart-beta
    title "Eksperyment C – maksymalne Records In/s"
    x-axis ["p=1", "p=2", "p=4", "p=8"]
    y-axis "Records In/s (tys.)" 0 --> 120
    bar [43.2, 69.9, 100, 106]
```

### Scenariusze A1–A2 (streaming 1000 odczytów/s)

![A1 – Flink Web UI](assets/a1/flink.png)
![A1 – Grafana Data Processing i Load Distribution](assets/a1/grafana_data_load.png)
![A1 – Grafana Hardware Monitoring](assets/a1/grafana_hw.png)

W A1 cały strumień obsługuje `worker-node-1`. W A2 obciążenie rozkłada się niemal równomiernie między oba workery, ale throughput pozostaje bez zmian ze względu na limit generatora wynoszący 1000 rekordów/s.

![A2 – Flink Web UI](assets/a2/flink.png)
![A2 – Grafana Data Processing i Load Distribution](assets/a2/grafana_data_load.png)
![A2 – Grafana Hardware Monitoring](assets/a2/grafana_hw.png)

### Scenariusze B1–B3 (streaming 15000 odczytów/s)

![B1 – Flink Web UI](assets/b1/flink.png)
![B1 – Grafana Data Processing i Load Distribution](assets/b1/grafana_data_load.png)
![B1 – Grafana Hardware Monitoring](assets/b1/grafana_hw.png)

![B2 – Flink Web UI](assets/b2/flink.png)
![B2 – Grafana Data Processing i Load Distribution](assets/b2/grafana_data_load.png)
![B2 – Grafana Hardware Monitoring](assets/b2/grafana_hw.png)

![B3 – Flink Web UI](assets/b3/flink.png)
![B3 – Grafana Data Processing i Load Distribution](assets/b3/grafana_data_load.png)
![B3 – Grafana Hardware Monitoring](assets/b3/grafana_hw.png)

We wszystkich wariantach throughput pozostaje bliski 15K rekordów/s. Dopiero przy `parallelism` równym 2 lub 4 obciążenie rozkłada się między oba hosty robocze.

### Scenariusze C1–C4 (backlog ~9 mln rekordów)

![C1 – Flink Web UI](assets/c1/flink.png)
![C1 – Grafana Data Processing i Load Distribution](assets/c1/grafana_data_load.png)
![C1 – Grafana Hardware Monitoring](assets/c1/grafana_hw.png)

![C2 – Flink Web UI](assets/c2/flink.png)
![C2 – Grafana Data Processing i Load Distribution](assets/c2/grafana_data_load.png)
![C2 – Grafana Hardware Monitoring](assets/c2/grafana_hw.png)

![C3 – Flink Web UI](assets/c3/flink.png)
![C3 – Grafana Data Processing i Load Distribution](assets/c3/grafana_data_load.png)
![C3 – Grafana Hardware Monitoring](assets/c3/grafana_hw.png)

![C4 – Flink Web UI](assets/c4/flink.png)
![C4 – Grafana Data Processing i Load Distribution](assets/c4/grafana_data_load.png)
![C4 – Grafana Hardware Monitoring](assets/c4/grafana_hw.png)

W scenariuszach backlogowych skala jest wyraźnie większa: od ~43K/s (`p=1`) do ~106K/s (`p=8`), przy zauważalnym wzroście obciążenia CPU workerów.

### 7.4. Analiza wyników

Wyniki potwierdzają główny cel projektu: Flink rozkłada obliczenia między węzły robocze, co znajduje odzwierciedlenie w wykorzystaniu ich zasobów. Widać to zarówno w panelach `Records In/s by TaskManager`, jak i w sekcjach sprzętowych CPU/RAM.

W eksperymentach A i B zwiększanie `parallelism` nie poprawiało przepustowości, ponieważ generator utrzymywał stałe tempo wejścia (odpowiednio ~1K/s i ~15K/s). Ponieważ tempo wejścia było stałe, eksperymenty te nie pozwalają ustalić maksymalnej przepustowości pojedynczej maszyny ani całego pipeline’u. Ich głównym efektem było przeniesienie części obciążenia z jednego workera na drugi.

Najmocniej skaluje się scenariusz backlogowy C: wzrost z ~43K/s (`p=1`) do ~100K/s (`p=4`) jest duży i dobrze widoczny. Przejście z `p=4` do `p=8` daje już mniejszy przyrost (do ~106K/s). W tym wariancie maksymalne obciążenie CPU osiągnęło 99%, co wskazuje na niemal pełne wykorzystanie zasobów obliczeniowych workerów i pomaga wyjaśnić niewielki dalszy wzrost przepustowości. Cztery partycje wejściowego topiku mogą również wpływać na malejące przyrosty, ponieważ ograniczają liczbę subtasków źródłowych, które mogą aktywnie pobierać dane.

Backpressure rośnie wraz z ciężarem scenariusza C (szczególnie na operatorze źródłowym), ale nie powoduje załamania potoku: `Records In/s` i `Records Out/s` pozostają blisko siebie. Oznacza to, że pipeline pozostaje stabilny, choć przy najwyższych poziomach równoległości koszt dalszego skalowania staje się coraz mniej korzystny.

---

## 8. Podsumowanie i wnioski

Projekt demonstracyjny pokazuje pełną ścieżkę przetwarzania strumieniowego: generator publikuje dane do Kafki, Flink odczytuje rekordy, wykonuje walidację i kluczową agregację stanu, a wynik trafia do drugiego tematu Kafki. Monitoring pozwala łączyć metryki przepływu z obciążeniem CPU i pamięci.

Kluczową implementacją jest 20-elementowa średnia krocząca per `sensor_id`, a nie Event Time, okna czasowe ani operacje batch. Każdy czujnik ma osobny stan przechowywany przez `KeyedProcessFunction`, co ilustruje, dlaczego `keyBy` jest istotny dla poprawnego rozdzielenia stanu.

Zrealizowane scenariusze potwierdzają dwa praktyczne punkty:

1. Przy stałym tempie napływu danych (A i B) zwiększenie `parallelism` poprawiało rozłożenie obciążenia między hosty, ale nie zwiększało throughput.
2. W eksperymencie z backlogiem (C) większa równoległość przyspieszała odczyt i przetwarzanie danych, choć uzyskiwane przyrosty malały przy wyższych wartościach `parallelism`.

Wyniki mają charakter obserwacyjny i odnoszą się do konkretnych konfiguracji sprzętowych oraz programowych. Brak wielokrotnych powtórzeń oznacza, że nie można na ich podstawie określić zmienności pomiarów ani formułować uniwersalnych wniosków o wydajności Apache Flink.

Wartość demonstracyjna projektu polega więc nie na „rekordach wydajności”, ale na czytelnym pokazaniu zależności: **jak konfiguracja równoległości wpływa na dystrybucję obciążeń i na granice skalowania w rzeczywistym DataStreamie Flinka**.

---

## 9. Źródła i dokumentacja

### Repozytorium projektu

- [chronomanta/flink_demo](https://github.com/chronomanta/flink_demo) – kod źródłowy projektu demonstracyjnego, konfiguracja Docker Compose i instrukcja uruchomienia

### Dokumentacja Apache Flink

Poniższe odnośniki opisują modele i mechanizmy Apache Flink; wartości i konfiguracje projektu odnoszą się do wersji 2.3.1.

- [Apache Flink — dokumentacja główna](https://nightlies.apache.org/flink/flink-docs-release-2.3/)
- [Flink DataStream API](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/overview/)
- [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/overview/)
- [Flink Kafka Connector](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/)
- [Flink State and Fault Tolerance](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/state/)
- [Flink Checkpoints](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/checkpointing/)
- [Flink Parallelism](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/execution/parallel_execution/)

### Dokumentacja pozostałych użytych technologii

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [Apache Kafka KRaft overview](https://kafka.apache.org/documentation/#kraft)
- [Prometheus documentation](https://prometheus.io/docs/)
- [Grafana documentation](https://grafana.com/docs/grafana/latest/)
- [Kafka UI GitHub repository](https://github.com/provectus/kafka-ui)

---
