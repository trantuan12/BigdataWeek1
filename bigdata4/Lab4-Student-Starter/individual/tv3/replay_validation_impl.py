"""Replay TV3's preliminary Validation run with the checked Silver fixture baseline."""

import json
from pathlib import Path
from runpy import run_path


lab_root = Path(__file__).resolve().parents[2]
decision_functions = run_path(str(lab_root / "templates" / "decision_impl.py"))
score_event = decision_functions["score_event"]
evaluate = decision_functions["evaluate"]


def fit_baseline(_rows: list[dict], _contract: dict) -> dict:
    """Load the independently computed baseline after the CLI verifies the fixture."""
    baseline_path = Path(__file__).with_name("baseline.json")
    return json.loads(baseline_path.read_text(encoding="utf-8"))
