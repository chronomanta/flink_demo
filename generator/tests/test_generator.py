import importlib.util
import json
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch


kafka = types.ModuleType("kafka")
kafka.KafkaProducer = object
kafka_errors = types.ModuleType("kafka.errors")
kafka_errors.KafkaError = type("KafkaError", (Exception,), {})
kafka_errors.KafkaTimeoutError = type("KafkaTimeoutError", (Exception,), {})
kafka.errors = kafka_errors
sys.modules.setdefault("kafka", kafka)
sys.modules.setdefault("kafka.errors", kafka_errors)

MODULE_PATH = Path(__file__).resolve().parents[1] / "src" / "generator.py"
SPEC = importlib.util.spec_from_file_location("generator", MODULE_PATH)
generator = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = generator
SPEC.loader.exec_module(generator)


class GeneratorTest(unittest.TestCase):
    def test_clamp(self):
        self.assertEqual(generator.clamp(-2.0, 0.0, 10.0), 0.0)
        self.assertEqual(generator.clamp(12.0, 0.0, 10.0), 10.0)
        self.assertEqual(generator.clamp(5.0, 0.0, 10.0), 5.0)

    def test_create_sensor_states_mapping(self):
        states = generator.create_sensor_states(21)

        self.assertEqual(len(states), 21)
        self.assertEqual(states[0].sensor_id, "sensor-001")
        self.assertEqual(states[0].building_id, "building-01")
        self.assertEqual(states[0].room_id, "room-01")
        self.assertEqual(states[5].building_id, "building-01")
        self.assertEqual(states[20].building_id, "building-01")
        self.assertEqual(states[20].room_id, "room-05")

    def test_update_sensor_measurements_has_valid_payload(self):
        state = generator.SensorState(
            "sensor-001", "building-01", "room-01",
            22.0, 45.0, 1012.0, 0.01, 0.01, 0.01,
        )

        with patch.object(generator.random, "random", return_value=0.5):
            with patch.object(generator.random, "uniform", side_effect=lambda low, high: (low + high) / 2):
                payload = generator.update_sensor_measurements(state)

        self.assertEqual(set(payload), {
            "sensor_id", "building_id", "room_id", "timestamp",
            "temperature", "humidity", "pressure",
        })
        self.assertEqual(payload["sensor_id"], "sensor-001")
        self.assertEqual(payload["temperature"], round(state.temperature, 2))
        self.assertRegex(payload["timestamp"], r"Z$")

    def test_stats_callbacks(self):
        stats = generator.Stats()
        stats.on_success(object())
        stats.on_error(RuntimeError("send failed"))

        self.assertEqual(stats.sent_ok, 1)
        self.assertEqual(stats.send_errors, 1)
        self.assertEqual(stats.last_error, "send failed")

    def test_parse_args_defaults_and_validation(self):
        with patch.object(sys, "argv", ["generator.py"]):
            args = generator.parse_args()

        self.assertEqual(args.rate, generator.DEFAULT_RATE)
        self.assertEqual(args.sensors, generator.DEFAULT_SENSORS)
        self.assertEqual(args.topic, generator.DEFAULT_TOPIC)

        with patch.object(sys, "argv", ["generator.py", "--rate", "0"]):
            with self.assertRaises(SystemExit):
                generator.parse_args()


if __name__ == "__main__":
    unittest.main()
