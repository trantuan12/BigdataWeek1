"""Regression tests for TV3 scoring and evaluation contract boundaries."""

import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from common import load_impl, read_json


class RoleCTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.impl = load_impl(os.environ.get("LAB4_IMPL", "templates/decision_impl.py"))
        cls.contract = read_json("schemas/decision_contract.json")

    def setUp(self):
        self.event = {
            "sensor_id": "S01",
            "temperature_c": "15.000001",
            "event_time_utc": "2026-02-10T08:00:00Z",
            "ingest_time_utc": "2026-02-10T08:15:00Z",
            "is_late": True,
        }
        self.baseline = {"S01": {"n": 30, "median_c": "20.00", "scale_c": "2.000000"}}

    def test_cold_score_rounds_half_up_before_comparison_at_900_seconds(self):
        result = self.impl.score_event(self.event, self.baseline, "2.50", self.contract)
        self.assertEqual(result, {"score": "2.500000", "route": "ALERT", "reason": "THRESHOLD"})

    def test_lag_over_900_seconds_holds_even_if_score_reaches_threshold(self):
        self.event.update(ingest_time_utc="2026-02-10T08:15:00.5Z", is_late=False)
        result = self.impl.score_event(self.event, self.baseline, "2.50", self.contract)
        self.assertEqual(result, {"score": "2.500000", "route": "HOLD", "reason": "LATE_FOR_ACTION"})

    def test_missing_or_small_baseline_has_priority_over_value_and_lag(self):
        event = {"sensor_id": "S01", "temperature_c": "invalid"}
        self.baseline["S01"]["n"] = 29
        for baseline in ({}, self.baseline):
            with self.subTest(baseline=baseline):
                result = self.impl.score_event(event, baseline, "2.50", self.contract)
                self.assertEqual(
                    result, {"score": None, "route": "HOLD", "reason": "INSUFFICIENT_BASELINE"}
                )

    def test_invalid_temperature_holds_before_lag_and_range_is_inclusive(self):
        for value in (None, "bad", "NaN", "Infinity", "-30.01", "60.01"):
            with self.subTest(value=value):
                event = {"sensor_id": "S01", "temperature_c": value}
                result = self.impl.score_event(event, self.baseline, "2.50", self.contract)
                self.assertEqual(result, {"score": None, "route": "HOLD", "reason": "INVALID_VALUE"})
        for value, score in (("-30.00", "25.000000"), ("60.00", "20.000000")):
            with self.subTest(value=value):
                event = dict(self.event, temperature_c=value)
                result = self.impl.score_event(event, self.baseline, "2.50", self.contract)
                self.assertEqual((result["route"], result["score"]), ("ALERT", score))

    def test_all_metrics_count_holds_outside_confusion_matrix(self):
        rows = [
            ("a", "ALERT", 1), ("b", "ALERT", 0),
            ("c", "NORMAL", 1), ("d", "NORMAL", 0),
            ("e", "HOLD", 1), ("f", "HOLD", 0),
        ]
        predictions = [{"record_id": record_id, "route": route} for record_id, route, _ in rows]
        labels = {record_id: label for record_id, _, label in rows}
        self.assertEqual(
            self.impl.evaluate(predictions, labels, self.contract),
            {
                "n": 6, "eligible": 4, "hold": 2, "tp": 1, "fp": 1, "tn": 1, "fn": 1,
                "alerts": 2, "positive_total": 3, "held_positive": 1, "precision": 0.5,
                "recall": 0.5, "f1": 0.5, "coverage": 4 / 6, "end_to_end_recall": 1 / 3,
                "cost_units": 84, "cost": 8.4,
            },
        )

    def test_metrics_for_empty_and_all_held_populations(self):
        empty = self.impl.evaluate([], {}, self.contract)
        for key in ("precision", "recall", "f1", "coverage", "end_to_end_recall"):
            self.assertIsNone(empty[key])
        held = self.impl.evaluate([{"record_id": "a", "route": "HOLD"}], {"a": 1}, self.contract)
        self.assertIsNone(held["recall"])
        self.assertEqual((held["end_to_end_recall"], held["coverage"], held["cost_units"]), (0, 0, 10))

    def test_predictions_and_labels_must_match_one_to_one(self):
        prediction = {"record_id": "a", "route": "NORMAL"}
        for predictions, labels in (
            ([{"route": "NORMAL"}], {"a": 1}),
            ([prediction, prediction], {"a": 0}),
            ([prediction], {"a": 1, "b": 0}),
            ([prediction], {"b": 0}),
            ([prediction], {"a": 2}),
            ([prediction], {"a": "1"}),
        ):
            with self.subTest(predictions=predictions, labels=labels), self.assertRaises(ValueError):
                self.impl.evaluate(predictions, labels, self.contract)
