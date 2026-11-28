# Member D two-minute demo

- **0:00–0:25** Open `make_action_key` in `templates/decision_impl.py`. Point to `source_row`, the source hash and `policy_id`. The same observation and policy produce the same key.
- **0:25–0:45** Open `stream_run_first.json`, `stream_run_restart.json` and `stream_run_replay.json` under `work/`. Explain the counts 600 new, 0 new and 600 replays.
- **0:45–1:15** Open `runtime_verification.json`. Trace `L4T000461` from source row 461 and S01's reading of 5.81 C to score 5.493727, independent approval and its ticket. Show one of the two near-threshold rejections.
- **1:15–2:00** Compare `failure.json`, `recovered.json` and `repeated.json`. Use `runtime_verification.json` to point out the one committed ticket and three pending jobs at HTTP 503. Explain how the receiver reuses the ticket on retry. End with the three distinct tickets and zero new effects on repeat.

The student's personal live or recorded demo is pending.
