"""Four assessed decision functions. Complete all four BEFORE freezing your policy.

Use Decimal with ROUND_HALF_UP. Do not read label files inside fit_baseline or score_event.
See schemas/decision_contract.json and Lab4_Decision_Support_Data_Driven_Action.docx
for exact formulas and edge-case specifications.
"""

import hashlib
import json
from collections import defaultdict
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from statistics import median


def fit_baseline(rows: list[dict], contract: dict) -> dict[str, dict]:
    """Fit per-sensor historical location and scale parameters on past Silver data.

    Returns:
        dict mapping sensor_id -> {
            "n": int,
            "median_c": str (2 decimal places),
            "mad_c": str (2 decimal places),
            "scale_c": str (6 decimal places),
        }

    Requirements:
        - Raise ValueError on duplicate record_id.
        - Raise ValueError if event_time_utc >= fit_cutoff_utc OR ingest_time_utc >= fit_cutoff_utc.
        - Raise ValueError on non-finite or out-of-range temperature_c (outside [-30, 60] C).
        - Retain valid historical late rows whose event and ingest timestamps are both before cutoff.
        - Compute scale_c = max(1.4826 * MAD, 0.50) using Decimal ROUND_HALF_UP.
        - Return statistics for all sensors present in rows (do not filter n < 30 here).
    """
    cutoff = datetime.fromisoformat(contract["fit_cutoff_utc"])
    min_temperature = Decimal(contract["min_temperature_c"])
    max_temperature = Decimal(contract["max_temperature_c"])
    mad_scale = Decimal(contract["mad_scale"])
    scale_floor = Decimal(contract["scale_floor_c"])

    temperatures = defaultdict(list)
    seen = set()
    for row in rows:
        record_id = row["record_id"]
        if record_id in seen:
            raise ValueError(f"duplicate historical record_id: {record_id!r}")
        seen.add(record_id)

        event_time = datetime.fromisoformat(row["event_time_utc"])
        ingest_time = datetime.fromisoformat(row["ingest_time_utc"])
        if event_time.tzinfo is None or ingest_time.tzinfo is None:
            raise ValueError(f"historical timestamps must include an offset: {record_id!r}")
        if event_time >= cutoff or ingest_time >= cutoff:
            raise ValueError(f"historical record reaches or exceeds cutoff: {record_id!r}")

        try:
            temperature = Decimal(str(row.get("temperature_c")))
        except InvalidOperation as exc:
            raise ValueError(f"invalid historical temperature: {record_id!r}") from exc
        if not temperature.is_finite() or not min_temperature <= temperature <= max_temperature:
            raise ValueError(f"invalid historical temperature: {record_id!r}")

        temperatures[row["sensor_id"]].append(temperature)

    baseline = {}
    for sensor_id, values in temperatures.items():
        center = median(values)
        mad = median([abs(value - center) for value in values])
        scale = max(mad_scale * mad, scale_floor)
        baseline[sensor_id] = {
            "n": len(values),
            "median_c": format(center.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP), "f"),
            "mad_c": format(mad.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP), "f"),
            "scale_c": format(scale.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP), "f"),
        }
    return baseline


def score_event(event: dict, baseline: dict, threshold: str, contract: dict) -> dict:
    """Score a single observation and route it to HOLD, ALERT, or NORMAL.

    Returns:
        {"score": str (6 decimal places) | None, "route": str, "reason": str}

    Priority order:
        1. Missing sensor in baseline or n < 30 -> {"score": None, "route": "HOLD", "reason": "INSUFFICIENT_BASELINE"}
        2. Unparseable, non-finite, or out-of-range temperature_c -> {"score": None, "route": "HOLD", "reason": "INVALID_VALUE"}
        3. Compute score = round_half_up(|temperature_c - median_c| / scale_c, 6)
        4. Arrival lag (ingest_time_utc - event_time_utc) > 900s -> {"score": score_str, "route": "HOLD", "reason": "LATE_FOR_ACTION"}
        5. Fresh event with Decimal(score_str) >= Decimal(str(threshold)) -> {"score": score_str, "route": "ALERT", "reason": "THRESHOLD"}
        6. Otherwise -> {"score": score_str, "route": "NORMAL", "reason": "BELOW_THRESHOLD"}
    """
    stats = baseline.get(event.get("sensor_id"))
    if stats is None or stats["n"] < contract["min_baseline_rows"]:
        return {"score": None, "route": "HOLD", "reason": "INSUFFICIENT_BASELINE"}

    try:
        temperature = Decimal(str(event.get("temperature_c")))
    except InvalidOperation:
        return {"score": None, "route": "HOLD", "reason": "INVALID_VALUE"}
    if not temperature.is_finite() or not (
        Decimal(contract["min_temperature_c"])
        <= temperature
        <= Decimal(contract["max_temperature_c"])
    ):
        return {"score": None, "route": "HOLD", "reason": "INVALID_VALUE"}

    quantum = Decimal(1).scaleb(-contract["score_decimal_places"])
    distance = abs(temperature - Decimal(stats["median_c"]))
    score = (distance / Decimal(stats["scale_c"])).quantize(quantum, rounding=ROUND_HALF_UP)
    score_text = format(score, "f")
    lag = datetime.fromisoformat(event["ingest_time_utc"]) - datetime.fromisoformat(
        event["event_time_utc"]
    )
    if lag > timedelta(seconds=contract["late_limit_seconds"]):
        return {"score": score_text, "route": "HOLD", "reason": "LATE_FOR_ACTION"}
    if score >= Decimal(str(threshold)):
        return {"score": score_text, "route": "ALERT", "reason": "THRESHOLD"}
    return {"score": score_text, "route": "NORMAL", "reason": "BELOW_THRESHOLD"}


def evaluate(predictions: list[dict], labels: dict[str, int], contract: dict) -> dict:
    """Compute confusion counts, coverage, eligible vs. end-to-end recall, and proxy cost.

    Returns a dict with 17 keys:
        n, eligible, hold, tp, fp, tn, fn, alerts, positive_total, held_positive,
        precision, recall, f1, coverage, end_to_end_recall, cost_units, cost.

    Requirements:
        - Raise ValueError if prediction record_ids contain duplicates, do not match
          labels keys 1-to-1, or if any label is not in {0, 1}.
        - Compute tp, fp, tn, fn over eligible rows (ALERT and NORMAL) only.
        - Return None for any ratio whose denominator is 0.
        - Include held_positive in positive_total for end_to_end_recall = tp / positive_total.
        - cost_units = 50*fn + 10*fp + 2*alerts + 10*hold; cost = cost_units / 10.
    """
    if any(label not in (0, 1) for label in labels.values()):
        raise ValueError("labels must be 0 or 1")

    seen = set()
    tp = fp = tn = fn = hold = held_positive = 0
    for prediction in predictions:
        record_id = prediction.get("record_id")
        if record_id is None or record_id not in labels:
            raise ValueError(f"prediction has no matching label: {record_id!r}")
        if record_id in seen:
            raise ValueError(f"duplicate prediction record_id: {record_id!r}")
        seen.add(record_id)

        route = prediction["route"]
        positive = labels[record_id] == 1
        if route == "ALERT":
            tp += positive
            fp += not positive
        elif route == "NORMAL":
            fn += positive
            tn += not positive
        elif route == "HOLD":
            hold += 1
            held_positive += positive
        else:
            raise ValueError(f"invalid prediction route: {route!r}")

    if len(seen) != len(labels):
        raise ValueError("labels contain record_ids with no prediction")

    n = len(predictions)
    eligible = n - hold
    alerts = tp + fp
    positive_total = tp + fn + held_positive
    weights = contract["cost_units"]
    cost_units = (
        weights["false_negative"] * fn
        + weights["false_positive"] * fp
        + weights["alert_review"] * alerts
        + weights["hold_review"] * hold
    )

    def ratio(numerator: int, denominator: int) -> float | None:
        return numerator / denominator if denominator else None

    return {
        "n": n,
        "eligible": eligible,
        "hold": hold,
        "tp": tp,
        "fp": fp,
        "tn": tn,
        "fn": fn,
        "alerts": alerts,
        "positive_total": positive_total,
        "held_positive": held_positive,
        "precision": ratio(tp, alerts),
        "recall": ratio(tp, tp + fn),
        "f1": ratio(2 * tp, 2 * tp + fp + fn),
        "coverage": ratio(eligible, n),
        "end_to_end_recall": ratio(tp, positive_total),
        "cost_units": cost_units,
        "cost": cost_units / contract["cost_display_divisor"],
    }


def make_action_key(team_id: str, event: dict, policy_id: str) -> str:
    """Build a deterministic SHA-256 semantic idempotency key for an event and policy.

    Hash UTF-8 json.dumps of:
        [team_id, event["source_object"], int(event["source_row"]),
         event["source_sha256"], event["record_id"], policy_id]
    with ensure_ascii=False and separators=(",", ":").
    Never include batch_id, checkpoint path, arrival order, or wall-clock timestamps.
    """
    key_fields = [
        team_id,
        event["source_object"],
        int(event["source_row"]),
        event["source_sha256"],
        event["record_id"],
        policy_id,
    ]
    payload = json.dumps(key_fields, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
