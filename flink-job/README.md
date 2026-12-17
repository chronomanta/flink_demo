# Flink Job (Java + Maven)

Moduł będzie zawierał job Apache Flink (DataStream API), który:

1. czyta dane z Kafka `sensor-data`,
2. wykonuje transformacje/agregacje,
3. zapisuje wynik do Kafka `sensor-processed`.

## Status

Szkielet projektu utworzony, bez logiki przetwarzania.

## Plan kolejnych kroków

- [ ] Dodać klasę `SensorStreamJob`
- [ ] Dodać model zdarzeń i parser JSON
- [ ] Dodać source/sink Kafka
- [ ] Dodać konfigurację parallelism do eksperymentów

