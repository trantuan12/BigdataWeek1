# Lab 4 group report — maximum four pages excluding machine evidence
## 1. Identity and mode
Team, members, approved Lab 3 release or declared fallback; hashes, table/version
binding and history cutoff; Spark or explicit functional fallback.
## 2. Policy selection

TV3 (Lê Toàn) calibrated on the 600 Validation observations for 2026-02-10 with `team-01`, the local profile's ID. The preliminary run used the verified course-fallback Silver fixture and an independent reference baseline over 9,710 historical rows for 20 sensors. The selected threshold is **1.50** on this baseline. The team must rerun calibration on the integrated decision code before initializing the sandbox and recording the policy lock.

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
First/restart/fresh-checkpoint evidence; semantic key fields; five selected alerts;
three independent approvals and two rejections, with record-specific reasons.
## 4. Failure and accountability
Before/after control/outbox/receiver states. Explain the commit/acknowledgement
window, why retry does not add a fourth ticket, and why PAUSE is not undo.
## 5. Dashboard and limitations
Historical Gold context, actual sample counts/timings, policy metrics, test metrics
only when independently supplied, anchored audit and source-to-ticket trace.
Explain bounded driver collection, synthetic-label limits and missing HA evidence.
## 6. Individual contributions and assistance
Link authored code/commands and cross-checks. Record external/AI help and how each
member independently verified the result. Never include credentials.

TV3 used Codex to implement `score_event` and `evaluate`, write boundary tests, and run the preliminary calibration. Seven TV3 regression tests and all six public T2 tests passed. A separate calculation using rational arithmetic reproduced the 600 selected-policy scores/routes and all 17 metrics for each of the seven policies. The repository's two public semantic-key tests require TV4's implementation. TV3's personal live or recorded demo is pending.
