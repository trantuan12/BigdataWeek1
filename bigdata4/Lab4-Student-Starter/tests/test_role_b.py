"""Role B regression tests for fit_baseline: bitemporal cutoff, input refusal, exact Decimal stats.

Runs the same cases against the frozen group file (templates/decision_impl.py, or LAB4_IMPL)
and against TV2's independent implementation (individual/tv2/fit_baseline_tv2.py).
"""

import os
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from common import load_impl, read_json


def row(record_id, temperature, sensor="S01", event="2026-02-02T03:00:00Z", ingest=None, late=False):
    return {
        "record_id": record_id,
        "sensor_id": sensor,
        "site": "zone-1",
        "event_time_utc": event,
        "ingest_time_utc": ingest or event,
        "is_late": late,
        "temperature_c": temperature,
    }


class _BaselineCases:
    IMPL_PATH = None

    @classmethod
    def setUpClass(cls):
        cls.impl = load_impl(cls.IMPL_PATH)
        cls.contract = read_json(ROOT / "schemas/decision_contract.json")

    def fit(self, rows):
        return self.impl.fit_baseline(rows, self.contract)

    def test_odd_median_mad_and_scale(self):
        rows = [row(f"r{i}", t) for i, t in enumerate(["20.00", "21.00", "22.00", "25.00", "30.00"])]
        # median 22, |dev| = 2,1,0,3,8 -> MAD 2, scale 1.4826*2 = 2.9652
        self.assertEqual(
            self.fit(rows),
            {"S01": {"n": 5, "median_c": "22.00", "mad_c": "2.00", "scale_c": "2.965200"}},
        )

    def test_even_median_is_exact_midpoint_and_rounds_half_up(self):
        rows = [row(f"r{i}", t) for i, t in enumerate(["20.00", "20.01", "20.04", "20.05"])]
        # median = (20.01+20.04)/2 = 20.025 -> "20.03"; |dev| = .025,.015,.015,.025 -> MAD .02
        stats = self.fit(rows)["S01"]
        self.assertEqual(stats["median_c"], "20.03")
        self.assertEqual(stats["mad_c"], "0.02")
        self.assertEqual(stats["scale_c"], "0.500000")  # 1.4826*0.02 < floor 0.50

    def test_scale_uses_unrounded_mad(self):
        rows = [row(f"r{i}", t) for i, t in enumerate(["0.00", "1.00", "2.00", "3.00", "4.01", "5.00"])]
        # median 2.5; sorted |dev| = .5,.5,1.5,1.51,2.5,2.5 -> MAD 1.505 (displayed "1.51")
        # scale must use exact MAD: 1.4826*1.505 = 2.231313 (NOT 1.4826*1.51 = 2.238726)
        stats = self.fit(rows)["S01"]
        self.assertEqual((stats["median_c"], stats["mad_c"], stats["scale_c"]), ("2.50", "1.51", "2.231313"))

    def test_scale_floor_applies_when_mad_is_zero(self):
        rows = [row(f"r{i}", "21.50") for i in range(7)]
        self.assertEqual(self.fit(rows)["S01"]["scale_c"], "0.500000")

    def test_keeps_small_sensors_and_all_sensor_ids(self):
        rows = [row("a", "20.00", "S01"), row("b", "30.00", "S02"), row("c", "31.00", "S02")]
        result = self.fit(rows)
        self.assertEqual(sorted(result), ["S01", "S02"])
        self.assertEqual((result["S01"]["n"], result["S02"]["n"]), (1, 2))
        self.assertEqual(result["S02"]["median_c"], "30.50")

    def test_historical_late_row_before_cutoff_is_retained(self):
        rows = [
            row("a", "20.00"),
            row("b", "22.00", event="2026-02-02T03:10:30Z", ingest="2026-02-02T03:40:30Z", late=True),
            row("c", "24.00", event="2026-02-08T23:59:00Z", ingest="2026-02-08T23:59:59Z"),
        ]
        self.assertEqual(self.fit(rows)["S01"]["n"], 3)

    def test_late_arrival_after_cutoff_is_leakage(self):
        rows = [
            row("a", "20.00"),
            row("b", "22.00", event="2026-02-08T23:00:00Z", ingest="2026-02-10T08:00:00Z", late=True),
        ]
        with self.assertRaises(ValueError):
            self.fit(rows)

    def test_cutoff_boundary_is_exclusive_on_both_timestamps(self):
        cutoff = "2026-02-09T00:00:00Z"
        for bad in (
            row("x", "20.00", event=cutoff, ingest=cutoff),
            row("x", "20.00", event="2026-02-08T23:59:59Z", ingest=cutoff),
            row("x", "20.00", event="2026-02-09T00:00:01+00:00", ingest="2026-02-09T00:00:02+00:00"),
            # 07:00+07:00 is exactly the cutoff instant expressed in another offset.
            row("x", "20.00", event="2026-02-09T06:59:00+07:00", ingest="2026-02-09T07:00:00+07:00"),
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.fit([row("a", "20.00"), bad])
        # 06:59:59+07:00 is 23:59:59Z, i.e. still before the cutoff.
        ok = row("y", "20.00", event="2026-02-09T06:59:58+07:00", ingest="2026-02-09T06:59:59+07:00")
        self.assertEqual(self.fit([row("a", "20.00"), ok])["S01"]["n"], 2)

    def test_duplicate_record_id_raises(self):
        with self.assertRaises(ValueError):
            self.fit([row("dup", "20.00"), row("dup", "21.00", sensor="S02")])

    def test_invalid_temperatures_raise_and_range_is_inclusive(self):
        for value in (None, "", "bad", "NaN", "Infinity", "-Infinity", float("nan"), "-30.01", "60.01"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.fit([row("a", value)])
        self.assertEqual(self.fit([row("a", "-30.00"), row("b", "60.00")])["S01"]["median_c"], "15.00")

    def test_bad_timestamps_raise(self):
        for bad in (
            row("a", "20.00", event=""),
            row("a", "20.00", ingest="yesterday"),
            row("a", "20.00", event="2026-02-02T03:00:00", ingest="2026-02-02T03:00:00"),  # no offset
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.fit([bad])

    def test_empty_input_returns_empty_baseline(self):
        self.assertEqual(self.fit([]), {})


class FrozenGroupImplTests(_BaselineCases, unittest.TestCase):
    IMPL_PATH = os.environ.get("LAB4_IMPL", str(ROOT / "templates/decision_impl.py"))


class Tv2IndependentImplTests(_BaselineCases, unittest.TestCase):
    IMPL_PATH = str(ROOT / "individual/tv2/fit_baseline_tv2.py")


if __name__ == "__main__":
    unittest.main()
