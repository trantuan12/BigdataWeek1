import hashlib
import json
import unittest

from templates.audit_impl import verify_audit


GENESIS = "0" * 64


def signed_entry(seq=1, **overrides):
    entry = {
        "seq": seq,
        "time_utc": "2026-02-11T09:40:00Z",
        "actor": "member-E",
        "action": "DENIED",
        "object_id": "",
        "details": {"reason": "Thiếu quyền reviewer", "nested": {"b": 2, "a": 1}},
        "prev_hash": GENESIS,
    }
    entry.update(overrides)
    data = json.dumps(entry, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    entry["hash"] = hashlib.sha256(data.encode("utf-8")).hexdigest()
    return entry


class AuditTests(unittest.TestCase):
    def test_valid_chain_with_unicode_and_empty_object_id(self):
        first = signed_entry()
        second = signed_entry(2, prev_hash=first["hash"])
        self.assertTrue(verify_audit([first, second], {"count": 2, "last_hash": second["hash"]}))

    def test_empty_log_requires_genesis_anchor(self):
        self.assertTrue(verify_audit([], {"count": 0, "last_hash": GENESIS}))
        for anchor in ({}, {"count": False, "last_hash": GENESIS},
                       {"count": 1, "last_hash": GENESIS}, {"count": 0, "last_hash": ""}):
            with self.subTest(anchor=anchor):
                self.assertFalse(verify_audit([], anchor))

    def test_rejects_malformed_entries_even_when_rehashed(self):
        missing_actor = signed_entry()
        del missing_actor["actor"]
        for entry in (missing_actor, signed_entry(True), signed_entry(2), signed_entry(actor=4),
                      signed_entry(details=[]), signed_entry(details={"score": float("nan")}),
                      signed_entry(prev_hash="1" * 64), signed_entry(unexpected="extra")):
            with self.subTest(entry=entry):
                self.assertFalse(verify_audit([entry], {"count": 1, "last_hash": entry["hash"]}))

    def test_rejects_wrong_anchor_and_container_types(self):
        entry = signed_entry()
        anchor = {"count": 1, "last_hash": entry["hash"]}
        self.assertFalse(verify_audit([entry], {**anchor, "last_hash": GENESIS}))
        self.assertFalse(verify_audit([entry], {**anchor, "count": 2}))
        self.assertFalse(verify_audit((entry,), anchor))
        self.assertFalse(verify_audit([entry], None))
