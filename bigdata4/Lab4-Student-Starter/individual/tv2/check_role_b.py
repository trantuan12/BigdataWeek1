#!/usr/bin/env python3
"""Role B (TV2 - Le Ngoc Minh Cuong, 24022277) independent cross-check for T1 & Lab 3 Gold context.

Run from the Lab4-Student-Starter root:
    python individual/tv2/check_role_b.py

Checks (all written to individual/tv2/role_b_check.json):
  B1  Trusted manifest: every input file matches bytes + SHA-256 (15/15 files).
  B2  Silver population: 9,710 rows, unique record_id, both timestamps < cutoff, range ok.
  B3  fit_baseline output (both frozen templates/decision_impl.py and TV2's
      individual/tv2/fit_baseline_tv2.py) == an independent Fraction re-implementation (20 sensors).
  B4  fit_baseline output == work/baseline.json and individual/tv3/baseline.json.
  B5  Leakage & contract mutations: late arrival after cutoff, event at cutoff, ingest at cutoff,
      duplicate id, NaN, Inf, out-of-range, and timezone-naive timestamps all raise ValueError;
      a historical late row before cutoff is retained.
  B6  Gold weighted site means = sum(sum_temperature_c) / sum(n_observations), compared with
      the (wrong) unweighted mean of daily means, and re-derived from the 9,710 Silver rows.
  B7  Policy/lock binding & Dashboard Section 1 cross-check: candidate_policy.json and
      lock_receipt.json match baseline_sha256, handoff_sha256, and decision_code_sha256;
      work/dashboard.html renders the exact weighted Gold site means (4dp).
"""
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from pathlib import Path

ROOT = Path.cwd()
sys.path.insert(0, str(ROOT / "src"))
from common import accept_handoff, digest, file_sha, load_impl, read_json, verify_inputs, write_json  # noqa: E402

OUT = ROOT / "individual/tv2/role_b_check.json"


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def frac_median(values: list[Fraction]) -> Fraction:
    ordered = sorted(values)
    mid = len(ordered) // 2
    return ordered[mid] if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / 2


def round_half_up(value: Fraction, places: int) -> str:
    """Round a Fraction half-up (away from zero for ties) without using Decimal arithmetic."""
    scale = 10 ** places
    scaled = value * scale
    sign = -1 if scaled < 0 else 1
    q, r = divmod(abs(scaled.numerator), scaled.denominator)
    if 2 * r >= scaled.denominator:
        q += 1
    q *= sign
    text = f"{abs(q) // scale}.{abs(q) % scale:0{places}d}" if places else str(abs(q))
    return ("-" if q < 0 else "") + text


def independent_baseline(rows: list[dict], contract: dict) -> dict:
    mad_scale = Fraction(contract["mad_scale"])
    floor = Fraction(contract["scale_floor_c"])
    by_sensor = defaultdict(list)
    for r in rows:
        by_sensor[r["sensor_id"]].append(Fraction(r["temperature_c"]))
    out = {}
    for sensor in sorted(by_sensor):
        values = by_sensor[sensor]
        med = frac_median(values)
        mad = frac_median([abs(v - med) for v in values])
        scale = max(mad_scale * mad, floor)
        out[sensor] = {
            "n": len(values),
            "median_c": round_half_up(med, 2),
            "mad_c": round_half_up(mad, 2),
            "scale_c": round_half_up(scale, contract["score_decimal_places"]),
        }
    return out


def expect_value_error(fn) -> dict:
    try:
        fn()
    except ValueError as exc:
        return {"raised": "ValueError", "message": str(exc), "pass": True}
    except Exception as exc:
        return {"raised": type(exc).__name__, "message": str(exc), "pass": False}
    return {"raised": None, "pass": False}


def main() -> None:
    contract = read_json(ROOT / "schemas/decision_contract.json")
    group_impl = load_impl(ROOT / "templates/decision_impl.py")
    tv2_impl = load_impl(ROOT / "individual/tv2/fit_baseline_tv2.py")
    cutoff = utc(contract["fit_cutoff_utc"])
    low, high = Decimal(contract["min_temperature_c"]), Decimal(contract["max_temperature_c"])
    report: dict = {
        "checker": "individual/tv2/check_role_b.py",
        "member": "Le Ngoc Minh Cuong (24022277, TV2 / Role B)",
        "role": "B",
        "checks": {},
    }
    checks = report["checks"]

    # B1 trusted manifest
    verified = verify_inputs(ROOT, ROOT / "manifests/inputs_convenience.json")
    checks["B1_trusted_manifest"] = {"files_verified": len(verified), "pass": len(verified) == 15}

    # B2 Silver population
    silver, gold, handoff = accept_handoff(ROOT, ROOT / "data/upstream")
    ids = [r["record_id"] for r in silver]
    after_event = sum(utc(r["event_time_utc"]) >= cutoff for r in silver)
    after_ingest = sum(utc(r["ingest_time_utc"]) >= cutoff for r in silver)
    out_of_range = sum(not (low <= Decimal(r["temperature_c"]) <= high) for r in silver)
    late_retained = sum(bool(r["is_late"]) for r in silver)
    checks["B2_silver_population"] = {
        "handoff_mode": handoff["mode"],
        "rows": len(silver),
        "duplicate_record_ids": len(ids) - len(set(ids)),
        "rows_event_ge_cutoff": after_event,
        "rows_ingest_ge_cutoff": after_ingest,
        "rows_out_of_range": out_of_range,
        "historical_late_rows_retained": late_retained,
        "max_event_time_utc": max(r["event_time_utc"] for r in silver),
        "max_ingest_time_utc": max(r["ingest_time_utc"] for r in silver),
        "pass": (
            len(silver) == 9710
            and len(ids) == len(set(ids))
            and after_event == after_ingest == out_of_range == 0
        ),
    }

    # B3 fit_baseline (frozen group & TV2 authored) vs independent Fraction implementation
    baseline_group = group_impl.fit_baseline(silver, contract)
    baseline_tv2 = tv2_impl.fit_baseline(silver, contract)
    reference = independent_baseline(silver, contract)
    mismatches_group = [
        s for s in sorted(set(baseline_group) | set(reference)) if baseline_group.get(s) != reference.get(s)
    ]
    mismatches_tv2 = [
        s for s in sorted(set(baseline_tv2) | set(reference)) if baseline_tv2.get(s) != reference.get(s)
    ]
    expected_sensors = [f"S{i:02d}" for i in range(1, 21)]
    checks["B3_independent_recompute"] = {
        "sensors": len(baseline_tv2),
        "all_S01_S20": sorted(baseline_tv2) == expected_sensors,
        "total_n": sum(v["n"] for v in baseline_tv2.values()),
        "min_n": min(v["n"] for v in baseline_tv2.values()),
        "max_n": max(v["n"] for v in baseline_tv2.values()),
        "floor_applied_sensors": [s for s, v in baseline_tv2.items() if v["scale_c"] == "0.500000"],
        "group_matches_fraction_reference": not mismatches_group,
        "tv2_matches_fraction_reference": not mismatches_tv2,
        "tv2_matches_frozen_group_impl": baseline_tv2 == baseline_group,
        "baseline_sha256": digest(baseline_tv2),
        "pass": (
            not mismatches_group
            and not mismatches_tv2
            and baseline_tv2 == baseline_group
            and sorted(baseline_tv2) == expected_sensors
            and sum(v["n"] for v in baseline_tv2.values()) == 9710
        ),
    }

    # B4 compare with work/baseline.json and individual/tv3/baseline.json
    work_baseline = ROOT / "work/baseline.json"
    tv3_baseline = ROOT / "individual/tv3/baseline.json"
    work_same = work_baseline.exists() and read_json(work_baseline) == baseline_tv2
    tv3_same = tv3_baseline.exists() and read_json(tv3_baseline) == baseline_tv2
    checks["B4_cli_baseline_json"] = {
        "work_baseline_identical": work_same,
        "tv3_reference_identical": tv3_same,
        "pass": work_same and tv3_same,
    }

    # B5 leakage / refusal mutations on a real Silver row (checked against both group and TV2 impls)
    base = dict(silver[0])
    cases = {
        "late_arrival_ingest_after_cutoff": dict(
            base,
            record_id="MUT1",
            event_time_utc="2026-02-08T23:00:00Z",
            ingest_time_utc="2026-02-10T08:00:00Z",
            is_late=True,
        ),
        "event_at_cutoff": dict(
            base,
            record_id="MUT2",
            event_time_utc=contract["fit_cutoff_utc"],
            ingest_time_utc=contract["fit_cutoff_utc"],
        ),
        "ingest_exactly_at_cutoff": dict(
            base,
            record_id="MUT3",
            event_time_utc="2026-02-08T23:59:59Z",
            ingest_time_utc=contract["fit_cutoff_utc"],
        ),
        "duplicate_record_id": dict(base),
        "nan_temperature": dict(base, record_id="MUT4", temperature_c="NaN"),
        "inf_temperature": dict(base, record_id="MUT5", temperature_c="Infinity"),
        "above_60": dict(base, record_id="MUT6", temperature_c="60.01"),
        "below_minus_30": dict(base, record_id="MUT7", temperature_c="-30.01"),
        "naive_timestamp_without_offset": dict(
            base,
            record_id="MUT8",
            event_time_utc="2026-02-02T03:10:30",
            ingest_time_utc="2026-02-02T03:40:30",
        ),
    }
    mutation_results = {}
    for name, m in cases.items():
        res_tv2 = expect_value_error(lambda m=m: tv2_impl.fit_baseline(silver + [m], contract))
        res_grp = expect_value_error(lambda m=m: group_impl.fit_baseline(silver + [m], contract))
        mutation_results[name] = {
            "tv2_raised": res_tv2["raised"],
            "group_raised": res_grp["raised"],
            "message": res_tv2.get("message"),
            "pass": res_tv2["pass"] and res_grp["pass"],
        }
    historical_late = dict(
        base,
        record_id="MUT_OK",
        event_time_utc="2026-02-02T03:10:30Z",
        ingest_time_utc="2026-02-02T03:40:30Z",
        is_late=True,
    )
    kept_tv2 = tv2_impl.fit_baseline(silver + [historical_late], contract)[base["sensor_id"]]["n"]
    kept_grp = group_impl.fit_baseline(silver + [historical_late], contract)[base["sensor_id"]]["n"]
    n0 = baseline_tv2[base["sensor_id"]]["n"]
    mutation_results["historical_late_before_cutoff_retained"] = {
        "sensor": base["sensor_id"],
        "n_before": n0,
        "n_after_tv2": kept_tv2,
        "n_after_group": kept_grp,
        "pass": kept_tv2 == n0 + 1 and kept_grp == n0 + 1,
    }
    checks["B5_leakage_mutations"] = {
        "cases": mutation_results,
        "pass": all(v["pass"] for v in mutation_results.values()),
    }

    # B6 Gold weighted site means
    site = defaultdict(lambda: {"n": 0, "sum": Decimal(0), "daily_means": [], "late": 0, "days": 0})
    for g in gold:
        s = site[g["site"]]
        s["n"] += g["n_observations"]
        s["sum"] += Decimal(g["sum_temperature_c"])
        s["daily_means"].append(Decimal(g["sum_temperature_c"]) / g["n_observations"])
        s["late"] += g["n_late"]
        s["days"] += 1
    silver_site = defaultdict(lambda: {"n": 0, "sum": Decimal(0), "late": 0})
    silver_day = defaultdict(lambda: {"n": 0, "sum": Decimal(0)})
    for r in silver:
        silver_site[r["site"]]["n"] += 1
        silver_site[r["site"]]["sum"] += Decimal(r["temperature_c"])
        silver_site[r["site"]]["late"] += bool(r["is_late"])
        day_key = (r["site"], r["event_time_utc"][:10])
        silver_day[day_key]["n"] += 1
        silver_day[day_key]["sum"] += Decimal(r["temperature_c"])
    day_mismatch = [
        f"{g['site']}/{g['event_date']}"
        for g in gold
        if silver_day[(g["site"], g["event_date"])]["n"] != g["n_observations"]
        or silver_day[(g["site"], g["event_date"])]["sum"] != Decimal(g["sum_temperature_c"])
    ]
    q = Decimal("0.000001")
    sites = {}
    for name in sorted(site):
        s, ss = site[name], silver_site[name]
        weighted = s["sum"] / s["n"]
        unweighted = sum(s["daily_means"]) / len(s["daily_means"])
        sites[name] = {
            "gold_days": s["days"],
            "n_observations": s["n"],
            "sum_temperature_c": format(s["sum"], "f"),
            "weighted_mean_c": format(weighted.quantize(q, ROUND_HALF_UP), "f"),
            "unweighted_mean_of_daily_means_c": format(unweighted.quantize(q, ROUND_HALF_UP), "f"),
            "difference_c": format((unweighted - weighted).quantize(q, ROUND_HALF_UP), "f"),
            "dashboard_4dp": format(weighted, ".4f"),
            "silver_n": ss["n"],
            "silver_mean_c": format((ss["sum"] / ss["n"]).quantize(q, ROUND_HALF_UP), "f"),
            "n_late": s["late"],
            "silver_n_late": ss["late"],
            "matches_silver": ss["n"] == s["n"] and ss["sum"] == s["sum"] and ss["late"] == s["late"],
        }
    checks["B6_gold_weighted_site_means"] = {
        "gold_rows": len(gold),
        "gold_total_observations": sum(v["n_observations"] for v in sites.values()),
        "formula": "site_mean = sum(sum_temperature_c) / sum(n_observations)  (never mean of daily means)",
        "gold_day_rows_not_matching_silver": day_mismatch,
        "sites": sites,
        "pass": len(gold) == 20 and not day_mismatch and all(v["matches_silver"] for v in sites.values()),
    }

    # B7 Policy / Lock receipt binding and Dashboard Section 1 cross-check
    policy = read_json(ROOT / "work/candidate_policy.json")
    lock_receipt = read_json(ROOT / "work/lock_receipt.json")
    dashboard_path = ROOT / "work/dashboard.html"
    code_sha = file_sha(ROOT / "templates/decision_impl.py")
    baseline_sha = digest(baseline_tv2)
    handoff_sha = digest(handoff)
    dashboard_rows = {}
    if dashboard_path.exists():
        html_text = dashboard_path.read_text(encoding="utf-8")
        for m in re.finditer(
            r"<tr><td>(zone-\d+)</td><td>(\d+)</td><td>(\d+\.\d{4})</td><td>(\d+)</td></tr>",
            html_text,
        ):
            dashboard_rows[m.group(1)] = {
                "n_observations": int(m.group(2)),
                "weighted_mean_4dp": m.group(3),
                "n_late": int(m.group(4)),
            }
    dashboard_matches = {
        name: (
            name in dashboard_rows
            and dashboard_rows[name]["n_observations"] == sites[name]["n_observations"]
            and dashboard_rows[name]["weighted_mean_4dp"] == sites[name]["dashboard_4dp"]
            and dashboard_rows[name]["n_late"] == sites[name]["n_late"]
        )
        for name in sorted(sites)
    }
    policy_bound = (
        policy.get("baseline_sha256") == baseline_sha
        and policy.get("handoff_sha256") == handoff_sha
        and policy.get("decision_code_sha256") == code_sha
        and lock_receipt.get("policy_id") == policy.get("policy_id")
        and lock_receipt.get("handoff_sha256") == handoff_sha
        and lock_receipt.get("decision_code_sha256") == code_sha
    )
    checks["B7_dashboard_and_policy_binding"] = {
        "policy_id": policy.get("policy_id"),
        "policy_and_lock_bound": policy_bound,
        "dashboard_present": dashboard_path.exists(),
        "dashboard_gold_rows": dashboard_rows,
        "dashboard_matches_weighted_gold": dashboard_matches,
        "pass": policy_bound and dashboard_path.exists() and all(dashboard_matches.values()),
    }

    report["inputs"] = {
        "silver_sha256": file_sha(ROOT / "data/upstream/silver_lab3.jsonl"),
        "gold_sha256": file_sha(ROOT / "data/upstream/gold_lab3.json"),
        "decision_impl_sha256": file_sha(ROOT / "templates/decision_impl.py"),
        "fit_baseline_tv2_sha256": file_sha(ROOT / "individual/tv2/fit_baseline_tv2.py"),
        "contract_sha256": digest(contract),
    }
    report["all_pass"] = all(c["pass"] is True for c in checks.values())
    write_json(OUT, report)
    for name, c in checks.items():
        print(f"{name:32s} {'PASS' if c['pass'] else 'FAIL'}")
    print(f"Written {OUT.relative_to(ROOT).as_posix()}  all_pass={report['all_pass']}")
    if not report["all_pass"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
