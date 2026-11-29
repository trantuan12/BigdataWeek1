"""Fifth assessed function, kept separate from the frozen decision_impl.py module."""

import hashlib
import json


def verify_audit(events: list[dict], anchor: dict) -> bool:
    """Verify an append-only SHA-256 hash chain against an external audit anchor.

    Requirements:
        - Check seq == 1..N in order, with initial prev_hash == "0" * 64.
        - Recompute each entry's SHA-256 digest over the canonical JSON of the entry
          WITHOUT its "hash" key (sort_keys=True, separators=(",", ":"),
          ensure_ascii=False, allow_nan=False) and verify it matches entry["hash"].
        - Verify anchor["count"] == len(events) and anchor["last_hash"] == final hash.
        - An empty log ([]) is valid only when anchor["count"] == 0 and
          anchor["last_hash"] == "0" * 64.
        - Return False cleanly on any missing field, type mismatch, or tamper attempt.
    """
    if not isinstance(events, list) or not isinstance(anchor, dict):
        return False

    count = anchor.get("count")
    last_hash = anchor.get("last_hash")
    if type(count) is not int or count != len(events) or not isinstance(last_hash, str):
        return False

    text_fields = ("time_utc", "actor", "action", "object_id", "prev_hash", "hash")
    entry_fields = {*text_fields, "seq", "details"}
    previous_hash = "0" * 64
    for seq, entry in enumerate(events, start=1):
        if not isinstance(entry, dict) or entry.keys() != entry_fields:
            return False
        if (
            type(entry["seq"]) is not int
            or entry["seq"] != seq
            or not isinstance(entry["details"], dict)
            or any(not isinstance(entry[field], str) for field in text_fields)
            or entry["prev_hash"] != previous_hash
        ):
            return False

        payload = {field: value for field, value in entry.items() if field != "hash"}
        try:
            encoded = json.dumps(
                payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
            ).encode("utf-8")
        except (TypeError, ValueError, RecursionError):
            return False
        previous_hash = hashlib.sha256(encoded).hexdigest()
        if entry["hash"] != previous_hash:
            return False

    return last_hash == previous_hash
