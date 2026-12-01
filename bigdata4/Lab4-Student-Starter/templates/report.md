# Lab 4 group report — maximum four pages excluding machine evidence
## 1. Identity and mode
The local run used team `team-01` with the declared course-fallback Lab 3 export. The manifest verified all 15 input hashes. Both historical timestamps precede 2026-02-09 00:00 UTC. The 9,710 Silver rows cover 20 sensors. See [input verification](../work/input_check.json) and [handoff](../work/handoff.json) for hashes and provenance. The archived streaming controls used Spark 4.0.1 with `local[2]` inside Docker. The review and dispatch evidence comes from a fresh run on the shared Action Server.

TV2 (24022277 Lê Ngọc Minh Cường) verified the bitemporal history cutoff (`event_time_utc < 2026-02-09T00:00:00Z` and `ingest_time_utc < 2026-02-09T00:00:00Z`, retaining all 220 historical late rows that arrived before the cutoff), exact Decimal Median/MAD baseline statistics across all 20 sensors (`S01–S20`, `n = 485..486`, `median_c = 22.00..23.90`, `mad_c = 2.00`, `scale_c = 2.965200`), and weighted Lab 3 Gold site means (`sum_temperature_c / sum(n_observations)`: `zone-1` 22.3123, `zone-2` 22.8136, `zone-3` 23.3132, `zone-4` 23.3979 °C, avoiding the 0.19–0.38 °C downward bias from unweighted daily averages caused by the 25-row partial day on 2026-02-06). See [baseline](../work/baseline.json) and [Role B verification](../individual/tv2/role_b_check.json).
## 2. Policy selection

TV3 (Lê Toàn) calibrated on the 600 Validation observations for 2026-02-10 with `team-01`, the local profile's ID. The preliminary run used the verified course-fallback Silver fixture and an independent reference baseline over 9,710 historical rows for 20 sensors. The selected threshold is **1.50** on this baseline. The integrated calibration reproduced those results before the sandbox initialized. The SHA-256 of the integrated decision file matches both [the policy](../work/candidate_policy.json) and [the lock receipt](../work/lock_receipt.json).

| Threshold or comparator | TP | FP | TN | FN | HOLD | Eligible Recall | End-to-End Recall | Cost units |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **1.50** | **85** | **32** | **462** | **1** | **20** | **98.84%** | **94.44%** | **804** |
| 2.00 | 82 | 23 | 471 | 4 | 20 | 95.35% | 91.11% | 840 |
| 2.50 | 61 | 16 | 478 | 25 | 20 | 70.93% | 67.78% | 1764 |
| 3.00 | 47 | 10 | 484 | 39 | 20 | 54.65% | 52.22% | 2364 |
| 3.50 | 27 | 4 | 490 | 59 | 20 | 31.40% | 30.00% | 3252 |
| `never_alert` | 0 | 0 | 494 | 86 | 20 | 0.00% | 0.00% | 4500 |
| `temperature_ge_30` | 38 | 12 | 482 | 48 | 20 | 44.19% | 42.22% | 2820 |

At `1.50`, precision is `85/117` (72.65%), F1 is `170/203` (83.74%), and coverage is `580/600` (96.67%). All 20 held observations arrived more than 900 seconds late. Four were labeled positive, so Eligible Recall is `85/86` and End-to-End Recall is `85/90`. Ratios with a zero denominator are undefined. The proxy charges `50 × FN + 10 × FP + 2 × alerts + 10 × HOLD`, which yields 804 units (80.4) at `1.50`. Compared with `2.00`, three fewer false negatives save 150 units, while nine extra false positives and twelve extra reviews add 114 units. The fixed-grid tie-break is fewer FN, fewer FP, then higher threshold. The run used Validation labels for selection.
## 3. Replay and review
The semantic key hashes the team ID, source object, integer row number, source SHA-256, record ID, and policy ID. The archived [initial run](../work/stream_run_first.json) inserted 600 decisions, the [restart](../work/stream_run_restart.json) read zero rows, and the [fresh-checkpoint replay](../work/stream_run_replay.json) replayed 600 decisions. The shared server independently recorded six ingest requests under the same policy, comprising three batches of 200 new decisions and three batches of 200 replays. Before D began, its ledger held 600 decisions including 113 pending alerts, zero tickets, and 659 audit entries. [Initial state](../work/role_d/initial_state.json)

| Test record | Sensor | Temperature (C) | Score | Review |
| --- | --- | ---: | ---: | --- |
| L4T000461 | S01 | 5.81 | 5.493727 | APPROVED |
| L4T000231 | S11 | 38.72 | 5.267773 | APPROVED |
| L4T000217 | S17 | 38.55 | 5.008094 | APPROVED |
| L4T000340 | S20 | 26.46 | 1.504114 | REJECTED |
| L4T000548 | S08 | 18.31 | 1.514232 | REJECTED |

Member D checked each record against the original CSV row and its SHA-256 before using the independent reviewer identity. The three approvals prioritized one cold drop and two hot spikes across three sensors. The two lowest alert scores were assigned to manual observation within the three-ticket lab exercise. [Source checks and review reasons](../work/role_d/runtime_verification.json)
## 4. Failure and accountability
Saved G01, G03 and G04 responses record HTTP 401 for an invalid credential, 403 for self-approval and 409 for an altered proposal. The shared-server audit records the corresponding denials at sequences 608–610. The isolated G02 check returned HTTP 403 for the reader-only analyst, with identical before/after business-state hashes and one added denial. G02 also returned HTTP 403 on the shared server and left decisions, outbox and tickets unchanged. The final snapshot records analyst denials at sequences 631 and 632. [Governance scorecard](governance_tests.csv) · [Shared sandbox G02 response](../work/role_e/g02_group_check.json) · [Final snapshot](../work/final_snapshot.json)

D reran G05–G11 on the shared server. Short-reason and non-alert probes returned 400 and 409 with unchanged business state. Dispatch before approval delivered zero. Three approvals and two rejections left three pending outbox jobs and no tickets. Dispatch while paused returned 409. After resume, the injected 503 left one committed receiver ticket and three pending jobs. A retry delivered all three jobs, reused the first ticket once, and left three distinct tickets. The next dispatch delivered zero. [State transitions](../work/role_d/runtime_verification.json)

The sender writes approval and its outbox job in one transaction. The receiver commits its ticket separately, so an acknowledgement can fail after that commit. The receiver uses the same action key on retry to reuse the ticket. Pause blocks new dispatch work and leaves committed tickets in place.
## 5. Dashboard and limitations
G12 verified all 670 entries against the anchor exported with D's final snapshot after the shared-server retry and repeat checks. All four cases passed. The original verified, and the edited, truncated and fully rehashed copies failed against the saved anchor. [Final snapshot](../work/final_snapshot.json) · [Anchor](../work/ta_anchor.json) · [G12](../work/audit_challenge.json)

The dashboard traces three tickets from source rows through review and dispatch among 600 decisions. Its nearest-rank p95 of 1.057 seconds uses six nonempty callback samples from the earlier single-machine Spark controls. The shared-server ingest audit measures batch counts. Validation supplies the labeled accuracy metrics, and Test supplied the action workload. The OpenLineage `START` and `COMPLETE` events share the dashboard render's run ID. [Dashboard](../work/dashboard.html) · [Summary](../work/dashboard_summary.json) · [OpenLineage](../work/lineage_dashboard.jsonl)

## 6. Individual contributions and assistance
Member A (24022484 Trần Anh Tuấn) verified all 15 input manifest hashes via `preflight` ([input_check.json](../work/input_check.json), [handoff.json](../work/handoff.json)), initialized the sandbox and code hash lock on WSL Ubuntu ([lock_receipt.json](../work/lock_receipt.json)), ran idempotent producer replay verification and reviewed the Spark 4.0.1 control runs (`first`, `restart`, `replay`), and executed the `G01` (`401`), `G03` (`403`), and `G04` (`409`) governance probes with zero business-state mutation. AI assistance supported environment checks and verification scripting. The archived HTTP denials were cross-checked against the shared-server audit. Member A's personal live or recorded demo is pending. [Individual report & demo](../individual/24022484_TranAnhTuan_RoleA.md)

TV2 (24022277 Lê Ngọc Minh Cường) implemented and verified `fit_baseline` ([authored module](../individual/tv2/fit_baseline_tv2.py), matching the frozen group `templates/decision_impl.py`), 24 unit tests across both modules ([test_role_b.py](../tests/test_role_b.py)), and the B1–B7 cross-check suite ([check_role_b.py](../individual/tv2/check_role_b.py), [role_b_check.json](../individual/tv2/role_b_check.json)). AI assistance supported test scaffolding and verification scripting. An independent `fractions.Fraction` re-implementation reproduced all 20 sensor baselines and re-derived the weighted Gold site means from the 9,710 Silver rows, matching section 1 of `work/dashboard.html` and the locked policy/receipt. TV2's personal live or recorded demo is pending. [Individual report & demo outline](../individual/24022277_LeNgocMinhCuong_RoleB.md)

TV3 (24022466 Lê Toàn) used AI assistance to implement `score_event` and `evaluate`, write boundary tests, and run the preliminary calibration. Seven TV3 regression tests and all six public T2 tests passed. A separate calculation using rational arithmetic reproduced the 600 selected-policy scores/routes and all 17 metrics for each of the seven policies. The two public semantic-key tests also passed after integration. TV3's personal live or recorded demo is pending. [Individual report and demo outline](../individual/24022466_LeToan_RoleC.md)

Member D (24022463 Đàm Quang Tiến) delivered the semantic key and reran G05 through G11 on the shared Action Server, exporting a paired final snapshot and anchor. AI assistance supported implementation and execution. The group can reproduce the results using the recorded CLI responses and compare the five source rows with the recorded review reasons. The personal live or recorded demonstration is pending. [Demo outline](../work/role_d/DEMO.md)

Member E (24022306 Nguyễn Tùng Dương) implemented `verify_audit`, verified analyst access control and reran G12 and the dashboard with OpenLineage on the 670-entry shared-server export. Member E's personal live or recorded demonstration is pending. [Role E audit code](audit_impl.py) · [Audit tests](../tests/test_audit.py) · [G12](../work/audit_challenge.json) · [Individual report and demo outline](../individual/24022306_NguyenTungDuong_RoleE.md)
