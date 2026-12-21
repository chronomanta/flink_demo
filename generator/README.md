# IoT Data Generator (Python)

The generator publishes IoT data to Kafka topic `sensor-data` and uses `sensor_id` as the message key, which keeps each sensor consistently mapped to the same partition.

## What It Generates

- 20 sensors by default,
- 5 buildings and multiple rooms,
- measurements: temperature, humidity, pressure,
- realistic gradual drift with occasional anomalies.

JSON message fields:

- `sensor_id`
- `building_id`
- `room_id`
- `timestamp` (UTC, ISO 8601)
- `temperature`
- `humidity`
- `pressure`

## Requirements

- Python 3
- running Kafka broker
- dependency from `requirements.txt`

## Installation

```bash
cd generator
./setup_venv.sh
source .venv/bin/activate
```

Manual alternative:

```bash
cd generator
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Configuration and CLI Parameters

```bash
python src/generator.py --help
```

Parameters:

- `--rate` - target messages per second (default `10`)
- `--sensors` - number of sensors (default `20`)
- `--duration` - run time in seconds, `0` = unlimited (default `0`)
- `--bootstrap-servers` - Kafka address (default `192.168.0.100:9092`)
- `--topic` - topic name (default `sensor-data`)

## Running

```bash
python src/generator.py
python src/generator.py --rate 100 --sensors 20 --duration 300
python src/generator.py --rate 500 --sensors 50 --duration 60
```

Example with a custom Kafka endpoint:

```bash
python src/generator.py --bootstrap-servers 192.168.0.100:9092
```

## Runtime Behavior

- the generator reports every few seconds:
  - successfully sent messages,
  - current throughput (`msg/s`),
  - send error count.
- `Ctrl+C` stops the generator gracefully (producer flush + close).

## Troubleshooting

If messages are not delivered despite a correct `--bootstrap-servers` value, check Kafka `KAFKA_ADVERTISED_LISTENERS`.
The broker may return a different address than the bootstrap endpoint (for example a sample `.env` address), which blocks delivery.

At startup the generator performs a short delivery test. If it fails, the process exits immediately with a diagnostic message instead of hanging on long send timeouts.
