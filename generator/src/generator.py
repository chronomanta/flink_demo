#!/usr/bin/env python3
import argparse
import json
import random
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Optional

from kafka import KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError

DEFAULT_BOOTSTRAP_SERVERS = "192.168.0.100:9092"
DEFAULT_TOPIC = "sensor-data"
DEFAULT_SENSORS = 20
DEFAULT_RATE = 10.0
DEFAULT_DURATION = 0
REPORT_INTERVAL_SECONDS = 5.0
MAX_CATCH_UP_SECONDS = 1.0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="IoT data generator for Apache Kafka.")
    parser.add_argument(
        "--rate",
        type=float,
        default=DEFAULT_RATE,
        help="Target message rate per second (default: 10).",
    )
    parser.add_argument(
        "--sensors",
        type=int,
        default=DEFAULT_SENSORS,
        help="Number of simulated sensors (default: 20).",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=DEFAULT_DURATION,
        help="Run duration in seconds; 0 means no limit (default: 0).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=DEFAULT_BOOTSTRAP_SERVERS,
        help=f"Kafka bootstrap servers (default: {DEFAULT_BOOTSTRAP_SERVERS}).",
    )
    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
        help=f"Kafka topic name (default: {DEFAULT_TOPIC}).",
    )
    args = parser.parse_args()

    if args.rate <= 0:
        parser.error("--rate must be > 0")
    if args.sensors <= 0:
        parser.error("--sensors must be > 0")
    if args.duration < 0:
        parser.error("--duration must be >= 0")

    return args


@dataclass
class SensorState:
    sensor_id: str
    building_id: str
    room_id: str
    temperature: float
    humidity: float
    pressure: float
    temp_velocity: float
    humidity_velocity: float
    pressure_velocity: float


class Stats:
    def __init__(self) -> None:
        self.sent_ok = 0
        self.send_errors = 0
        self.last_error: Optional[str] = None

    def on_success(self, _metadata: object) -> None:
        self.sent_ok += 1

    def on_error(self, exc: BaseException) -> None:
        self.send_errors += 1
        self.last_error = str(exc)


def clamp(value: float, lower: float, upper: float) -> float:
    return max(lower, min(upper, value))


def create_sensor_states(sensor_count: int) -> List[SensorState]:
    states: List[SensorState] = []
    buildings = 5
    rooms_per_building = 8
    for i in range(sensor_count):
        building_number = (i % buildings) + 1
        room_number = ((i // buildings) % rooms_per_building) + 1
        states.append(
            SensorState(
                sensor_id=f"sensor-{i + 1:03d}",
                building_id=f"building-{building_number:02d}",
                room_id=f"room-{room_number:02d}",
                temperature=random.uniform(20.0, 24.5),
                humidity=random.uniform(40.0, 52.0),
                pressure=random.uniform(1009.0, 1018.0),
                temp_velocity=random.uniform(-0.02, 0.02),
                humidity_velocity=random.uniform(-0.05, 0.05),
                pressure_velocity=random.uniform(-0.015, 0.015),
            )
        )
    return states


def update_sensor_measurements(state: SensorState) -> Dict[str, object]:
    # Powolne dryfowanie + lekkie tłumienie, aby wartości były stabilne.
    state.temp_velocity = clamp(
        (state.temp_velocity + random.uniform(-0.015, 0.015)) * 0.92, -0.07, 0.07
    )
    state.humidity_velocity = clamp(
        (state.humidity_velocity + random.uniform(-0.04, 0.04)) * 0.9, -0.2, 0.2
    )
    state.pressure_velocity = clamp(
        (state.pressure_velocity + random.uniform(-0.01, 0.01)) * 0.9, -0.05, 0.05
    )

    state.temperature = clamp(state.temperature + state.temp_velocity, 16.0, 33.0)
    state.humidity = clamp(state.humidity + state.humidity_velocity, 20.0, 80.0)
    state.pressure = clamp(state.pressure + state.pressure_velocity, 985.0, 1035.0)

    anomaly_roll = random.random()
    if anomaly_roll < 0.006:
        state.temperature = clamp(state.temperature + random.uniform(4.0, 9.0), 16.0, 45.0)
    elif anomaly_roll < 0.012:
        state.humidity = clamp(state.humidity + random.choice([-1.0, 1.0]) * random.uniform(8.0, 18.0), 8.0, 95.0)

    return {
        "sensor_id": state.sensor_id,
        "building_id": state.building_id,
        "room_id": state.room_id,
        "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "temperature": round(state.temperature, 2),
        "humidity": round(state.humidity, 2),
        "pressure": round(state.pressure, 2),
    }


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        linger_ms=5,
        retries=3,
        request_timeout_ms=10000,
        delivery_timeout_ms=30000,
        max_block_ms=5000,
        value_serializer=lambda payload: json.dumps(payload, separators=(",", ":")).encode("utf-8"),
    )


def wait_for_topic_ready(producer: KafkaProducer, topic: str, timeout_seconds: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            partitions = producer.partitions_for(topic)
            if partitions:
                return True
        except KafkaError:
            pass
        time.sleep(0.5)
    return False


def safe_close_producer(producer: KafkaProducer, stats: Stats) -> None:
    try:
        producer.flush(timeout=1)
    except KafkaTimeoutError as exc:
        stats.on_error(exc)
        print(f"Flush warning: {exc}", file=sys.stderr, flush=True)
    except Exception as exc:
        print(f"Flush warning: {exc}", file=sys.stderr, flush=True)

    try:
        producer.close(timeout=0)
    except Exception as exc:
        print(f"Close warning: {exc}", file=sys.stderr, flush=True)
        try:
            sender = getattr(producer, "_sender", None)
            if sender is not None and hasattr(sender, "force_close"):
                sender.force_close()
            producer._closed = True  # type: ignore[attr-defined]
        except Exception:
            pass


def startup_delivery_check(
    producer: KafkaProducer,
    topic: str,
    state: SensorState,
) -> Optional[str]:
    probe_message = update_sensor_measurements(state)
    try:
        future = producer.send(
            topic,
            key=state.sensor_id.encode("utf-8"),
            value=probe_message,
        )
        future.get(timeout=10)
    except Exception as exc:
        return str(exc)
    return None


def run_generator(args: argparse.Namespace) -> int:
    states = create_sensor_states(args.sensors)
    stats = Stats()
    sensor_index = 0
    stop_requested = False

    def handle_signal(_signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True
        print("\nStopping generator...", flush=True)

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    try:
        producer = create_producer(args.bootstrap_servers)
    except Exception as exc:
        print(f"Failed to create Kafka producer: {exc}", file=sys.stderr)
        return 2

    if not wait_for_topic_ready(producer, args.topic, timeout_seconds=10.0):
        print(
            f"Kafka/topic not ready. Cannot fetch metadata for topic '{args.topic}' via '{args.bootstrap_servers}'.",
            file=sys.stderr,
            flush=True,
        )
        safe_close_producer(producer, stats)
        return 3

    startup_error = startup_delivery_check(producer, args.topic, states[0])
    if startup_error:
        print(
            "Startup delivery check failed. Unable to deliver messages to Kafka. "
            "Check network routing/firewall and KAFKA_ADVERTISED_LISTENERS. "
            f"Details: {startup_error}",
            file=sys.stderr,
            flush=True,
        )
        safe_close_producer(producer, stats)
        return 4

    start_ts = time.monotonic()
    next_report_ts = start_ts + REPORT_INTERVAL_SECONDS
    next_emit_ts = start_ts
    end_ts = start_ts + args.duration if args.duration > 0 else None
    emit_interval = 1.0 / args.rate
    sent_attempts = 0
    last_report_ok = 0
    last_report_ts = start_ts

    print(
        "Starting IoT generator "
        f"(topic={args.topic}, bootstrap={args.bootstrap_servers}, rate={args.rate:.2f} msg/s, sensors={args.sensors}, duration={args.duration}s)",
        flush=True,
    )

    try:
        while not stop_requested:
            now = time.monotonic()
            elapsed = now - start_ts
            if end_ts is not None and now >= end_ts:
                print("Duration reached. Stopping...", flush=True)
                break

            if now >= next_emit_ts and not stop_requested:
                due_messages = int((now - next_emit_ts) / emit_interval) + 1
                max_batch = max(1, int(args.rate * MAX_CATCH_UP_SECONDS))
                batch_size = min(due_messages, max_batch)

                if due_messages > max_batch:
                    next_emit_ts = now

                for _ in range(batch_size):
                    now = time.monotonic()
                    if stop_requested or (end_ts is not None and now >= end_ts):
                        break

                    state = states[sensor_index]
                    message = update_sensor_measurements(state)

                    try:
                        future = producer.send(
                            args.topic,
                            key=state.sensor_id.encode("utf-8"),
                            value=message,
                        )
                        sent_attempts += 1
                        future.add_callback(stats.on_success)
                        future.add_errback(stats.on_error)
                    except KafkaError as exc:
                        stats.on_error(exc)
                        print(f"Send error: {exc}", file=sys.stderr, flush=True)
                    except Exception as exc:
                        stats.on_error(exc)
                        print(f"Unexpected send error: {exc}", file=sys.stderr, flush=True)

                    sensor_index = (sensor_index + 1) % len(states)
                    next_emit_ts += emit_interval

                now = time.monotonic()
                elapsed = now - start_ts

            if now >= next_report_ts:
                report_delta = max(now - last_report_ts, 1e-9)
                delta_ok = stats.sent_ok - last_report_ok
                throughput = delta_ok / report_delta
                last_error_suffix = f", last_error={stats.last_error}" if stats.last_error else ""
                print(
                    f"[{elapsed:7.1f}s] sent_ok={stats.sent_ok}, send_errors={stats.send_errors}, throughput={throughput:.2f} msg/s{last_error_suffix}",
                    flush=True,
                )
                last_report_ok = stats.sent_ok
                last_report_ts = now
                next_report_ts += REPORT_INTERVAL_SECONDS

            sleep_for = min(max(next_emit_ts - time.monotonic(), 0.0), 0.2)
            if sleep_for > 0:
                time.sleep(sleep_for)

            if end_ts is not None and time.monotonic() >= end_ts:
                print("Duration reached. Stopping...", flush=True)
                break
    finally:
        safe_close_producer(producer, stats)

    total_time = max(time.monotonic() - start_ts, 1e-9)
    avg_rate = stats.sent_ok / total_time
    print(
        f"Finished. attempts={sent_attempts}, sent_ok={stats.sent_ok}, send_errors={stats.send_errors}, avg_throughput={avg_rate:.2f} msg/s",
        flush=True,
    )
    return 0


def main() -> None:
    args = parse_args()
    exit_code = run_generator(args)
    raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
