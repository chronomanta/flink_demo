# Plan eksperymentów (Flink parallelism i wydajność)

Ten dokument opisuje plan testów dla środowiska demonstracyjnego.

## Zakres

- porównanie `parallelism = 1`, `2`, `4`,
- pomiar throughput i latency,
- obserwacja rozmieszczenia operatorów na TaskManagerach,
- testy przy różnym obciążeniu generatora.

## Scenariusze parallelism

1. **Parallelism = 1**
   - baseline (minimum zasobów),
   - punkt odniesienia do kolejnych pomiarów.
2. **Parallelism = 2**
   - równoległość rozłożona między TaskManagerami.
3. **Parallelism = 4**
   - pełniejsze użycie partycji `sensor-data` (4 partycje).

## Metryki do zebrania

- **Throughput**:
  - rekordy/s na wejściu i wyjściu.
- **Latency**:
  - opóźnienie end-to-end (generator -> sink).
- **Zużycie zasobów**:
  - CPU i RAM na hostach control/worker (np. `192.168.0.100`, `192.168.0.101`, `192.168.0.102`).

## Obserwacja operatorów

- sprawdzić w UI Flinka, gdzie trafiają subtaski,
- zanotować równomierność rozkładu między TaskManagerami,
- porównać, czy większy parallelism redukuje wąskie gardła.

## Testy obciążenia generatora

Planowane poziomy:

- **niski** (np. 50 msg/s),
- **średni** (np. 200 msg/s),
- **wysoki** (np. 500+ msg/s).

TODO (kolejny etap):

- doprecyzować finalne wartości obciążenia,
- dodać szablon tabeli z wynikami,
- opisać metodę pomiaru latency.
