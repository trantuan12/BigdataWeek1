# Member E two-minute demo

- **0:00–0:25** Open the [group G02 result](g02_group_check.json). Show HTTP 403 and explain that the analyst attempt logged `DENIED` while decisions, outbox and tickets stayed unchanged.
- **0:25–0:55** Open [`verify_audit`](../../templates/audit_impl.py). Show how sequence numbers, `prev_hash`, SHA-256 over canonical JSON, and the anchor's count and last hash are checked.
- **0:55–1:25** Open [G12 results](../audit_challenge.json). Explain the four outcomes. Editing the first entry and rehashing all links still changes the last hash pinned by the old anchor. Truncation also changes the count.
- **1:25–2:00** Open the [dashboard](../dashboard.html) and find `L4T000461` in the action trace. Match source row 461 in [part-002.csv](../../data/events/test/part-002.csv) to the dispatched decision `53f7d9f38eace65d`, reviewer `member-D` and ticket `TICKET-53f7d9f38eace65d`. Show the matching START and COMPLETE run IDs in [OpenLineage](../lineage_dashboard.jsonl).

The demo outline is ready for the student's live or recorded presentation.
