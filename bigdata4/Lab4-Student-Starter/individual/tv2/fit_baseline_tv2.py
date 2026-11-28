"""TV2 (Role B) independent implementation of fit_baseline.

The group's templates/decision_impl.py is frozen by work/lock_receipt.json, so this file keeps
TV2's authored implementation separately. check_role_b.py proves that it produces exactly the
same baseline as the frozen template on the 9,710 Silver rows, and tests/test_role_b.py runs the
same boundary tests against both implementations.
"""
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP


def fit_baseline(rows: list[dict], contract: dict) -> dict[str, dict]:
    """Per-sensor median / MAD / scale on history known strictly before the cutoff."""
    cutoff = _parse_utc(contract["fit_cutoff_utc"], "fit_cutoff_utc")
    low = Decimal(str(contract["min_temperature_c"]))
    high = Decimal(str(contract["max_temperature_c"]))

    seen_ids = set()
    by_sensor: dict[str, list[Decimal]] = {}
    for index, row in enumerate(rows):
        record_id = row.get("record_id")
        if record_id is None or record_id == "":
            raise ValueError(f"row {index}: missing record_id")
        if record_id in seen_ids:
            raise ValueError(f"duplicate record_id: {record_id!r}")
        seen_ids.add(record_id)

        sensor_id = row.get("sensor_id")
        if sensor_id is None or sensor_id == "":
            raise ValueError(f"{record_id}: missing sensor_id")

        # Bitemporal cutoff: the row must have happened AND been known before the cutoff.
        event_time = _parse_utc(row.get("event_time_utc"), f"{record_id}.event_time_utc")
        ingest_time = _parse_utc(row.get("ingest_time_utc"), f"{record_id}.ingest_time_utc")
        if event_time >= cutoff:
            raise ValueError(f"{record_id}: event_time_utc is not before the fit cutoff")
        if ingest_time >= cutoff:
            raise ValueError(f"{record_id}: ingest_time_utc is not before the fit cutoff (leakage)")

        raw = row.get("temperature_c")
        if raw is None or isinstance(raw, bool):
            raise ValueError(f"{record_id}: missing temperature_c")
        try:
            temperature = Decimal(str(raw).strip())
        except InvalidOperation as exc:
            raise ValueError(f"{record_id}: unparseable temperature_c {raw!r}") from exc
        if not temperature.is_finite():
            raise ValueError(f"{record_id}: non-finite temperature_c {raw!r}")
        if not low <= temperature <= high:
            raise ValueError(f"{record_id}: temperature_c {temperature} outside [{low}, {high}]")

        by_sensor.setdefault(sensor_id, []).append(temperature)

    mad_scale = Decimal(str(contract["mad_scale"]))
    floor = Decimal(str(contract["scale_floor_c"]))
    two_dp = Decimal("0.01")
    six_dp = Decimal(1).scaleb(-contract["score_decimal_places"])

    baseline = {}
    for sensor_id in sorted(by_sensor):
        values = by_sensor[sensor_id]
        median = _exact_median(values)
        mad = _exact_median([abs(v - median) for v in values])
        scale = max(mad_scale * mad, floor)  # exact (unrounded) MAD
        baseline[sensor_id] = {
            "n": len(values),
            "median_c": format(median.quantize(two_dp, rounding=ROUND_HALF_UP), "f"),
            "mad_c": format(mad.quantize(two_dp, rounding=ROUND_HALF_UP), "f"),
            "scale_c": format(scale.quantize(six_dp, rounding=ROUND_HALF_UP), "f"),
        }
    return baseline


def _parse_utc(value, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field}: missing timestamp")
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field}: unparseable timestamp {value!r}") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{field}: timestamp must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def _exact_median(values: list[Decimal]) -> Decimal:
    """Exact Decimal median; even length -> exact midpoint of the two middle values."""
    if not values:
        raise ValueError("median of empty sequence")
    ordered = sorted(values)
    mid = len(ordered) // 2
    return ordered[mid] if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / Decimal(2)
