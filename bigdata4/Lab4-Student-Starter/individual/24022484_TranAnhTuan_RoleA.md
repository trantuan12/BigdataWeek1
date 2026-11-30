# BÁO CÁO CÁ NHÂN — INDIVIDUAL ASSESSMENT

**Học phần:** Cloud-Native Big Data Infrastructure & Governance  
**Bài thực hành:** Lab 4 — Decision Support & Data-Driven Action

| Thông tin | Nội dung |
|---|---|
| Họ và tên | Trần Anh Tuấn |
| MSSV | 24022484 |
| Vai trò | Role A — Input Integrity, Sandbox & Streaming Producer |
| Nhiệm vụ chính | Kiểm tra đầu vào (`preflight`), khóa mã/policy & vận hành Action Server (`init_sandbox`), chạy kiểm chứng Spark/replay (`T3`), kiểm thử `G01`/`G03`/`G04` (`T4`) |
| Nhiệm vụ chéo | Đối chiếu chéo khóa policy, tính nhất quán `validate_policy`, và chuỗi audit hợp nhất 670 bản ghi (`G01–G11`) |
| Nhóm thực hiện | `bd-g10` / `team-01` |
| Commits chính | `72bdad4` (`role A phan 1`), `62188e0` (`role A phan 2: sandbox, G01/G03/G04 probes and evidence`) |
| Môi trường chạy | Windows (Python 3.11.9, Java 23.0.2, PySpark 4.0.1) + WSL 2 Ubuntu (Python 3.14.4 chạy Action Server `0.0.0.0:8765`, nối tunnel cho nhóm qua `ngrok`) & Spark 4.0.1 `local[2]` |
| Trusted Manifest SHA-256 | `1a4a8475166bea72626ea3b4fc4fdf84b1681dac18f7fa58844b7e60b7fc806e` |
| Locked Policy ID | `d6f6c09805b027415068f1a747f36ad51b6fdc57d0ebfaf11e40d34fdaa73b85` (`threshold = 1.50`) |
| Decision Code SHA-256 | `aef5159cd84701151d1b07a68451298ea5482dc618442e7e0c581b85c85c03cc` |
| Shared Audit Anchor | `count = 670`, `last_hash = 2e6e24a041c0ef93efcf072fde007b2fe79916984d4f586f3d794b4360721852` |

---

## Phần 1: Đóng góp kỹ thuật (10 điểm)

### Trước khi thực hiện

Sau khi tiếp nhận các bảng Silver (9.710 dòng) và Gold (20 nhóm) từ Lab 3 cùng các file kiểm định Validation/Test mới, nhóm cần chuyển từ phân tích thụ động sang hệ thống ra quyết định và tạo ticket kiểm tra cảm biến (`INSPECT_SENSOR`) có kiểm soát. Tuy nhiên, hệ thống sẽ mất an toàn ngay từ gốc nếu gặp một trong ba rủi ro:

1. **Đầu vào hoặc logic bị thay đổi âm thầm:** Không xác minh SHA-256 cho 15 file đầu vào hoặc để mã chấm điểm thay đổi sau khi hiệu chỉnh ngưỡng trên Validation.
2. **Xử lý trùng lặp khi replay luồng dữ liệu:** Spark Structured Streaming đọc lại cùng một tập file CSV qua checkpoint mới có thể đẩy lại toàn bộ đề xuất; nếu phía nhận không chống trùng bằng khóa ngữ nghĩa (semantic key), các ticket giả mạo/trùng lặp sẽ phát sinh.
3. **Thiếu ranh giới phân tách vai trò (RBAC & Separation of Duties) và rò rỉ bí mật:** Tài khoản `producer` trong sandbox được cấp cả vai trò `reviewer`, nên phải chứng minh `member-A` không thể tự duyệt đề xuất của chính mình (`G03`), token sai bị từ chối (`G01`), payload bị sửa điểm bị chặn (`G04`), đồng thời không để lọt token/SQLite lên Git hay gói nộp bài.

Vai trò của tôi (Thành viên A) là kiểm tra tính toàn vẹn đầu vào (`preflight`), thiết lập quy tắc `.gitignore`, khởi tạo sandbox dùng chung trên WSL Ubuntu, khóa policy/code hash, phối hợp/kiểm chứng 3 lần chạy Spark (`first`, `restart`, `replay`) và thực thi các phép thử từ chối `G01`, `G03`, `G04`.

---

### Công việc đã làm

- **Kiểm định 15 file đầu vào (`preflight`) & cấu hình chống rò rỉ bí mật:**
  - Chạy `python tools/run_lab.py preflight --trusted-manifest manifests/inputs_convenience.json` để xác minh SHA-256 của 15/15 file đầu vào (`Inputs verified.`).
  - Thiết lập `.gitignore` chặn tuyệt đối `**/work/sandbox/`, `*.token`, `*.sqlite`, `*.db`, `**/work/checkpoint-*/` trước khi push commit đầu tiên (`72bdad4`).
- **Khởi tạo Sandbox dùng chung trên WSL 2 Ubuntu & Khóa mã nguồn:**
  - Sau khi B, C, D hoàn thiện [`templates/decision_impl.py`](../templates/decision_impl.py) và hiệu chỉnh ra ngưỡng `1.50` ([`candidate_policy.json`](../work/candidate_policy.json)), chạy `python3 tools/init_sandbox.py --reset` trong WSL Ubuntu để tạo `work/sandbox/service_config.json`, 4 role token (`producer`, `reviewer`, `analyst`, `operator` — giữ cục bộ ngoài Git) và khóa hash vào [`lock_receipt.json`](../work/lock_receipt.json).
  - Khởi chạy [`src/action_server.py`](../src/action_server.py) trên WSL (`0.0.0.0:8765`, cô lập 2 DB `control.sqlite` và `receiver.sqlite`) và mở tunnel cho D và E cùng kết nối thao tác trực tiếp trên **cùng một chuỗi audit dùng chung** (tổng 670 bản ghi).
- **Kiểm chứng Streaming & Idempotent Replay (`T3`):**
  - Xác nhận 3 lần chạy `--mode spark` (Spark 4.0.1 `local[2]`) trên 3 file `part-000..002.csv` (600 dòng): `first` (`checkpoint-1`), `restart` (`checkpoint-1`), `replay` (`checkpoint-2`).
  - Trên server WSL dùng chung, thực hiện nạp 600 đề xuất qua [`tools/stream_decisions.py`](../tools/stream_decisions.py) (`new=600, replay=0` tại `seq 202, 403, 604`) và chạy lặp (`new=0, replay=600` tại `seq 605, 606, 607`), giữ nguyên vẹn 3 file log Spark trong `work/`.
- **Thực thi Negative Governance Probes (`G01`, `G03`, `G04`):**
  - Dùng [`tools/probe_governance.py`](../tools/probe_governance.py) trên WSL kiểm thử `bad-token` (`G01`), `self-review` (`G03`), và `changed-payload` (`G04`), đối chiếu khớp cả file JSON đầu ra lẫn bản ghi `DENIED` trong [`final_snapshot.json`](../work/final_snapshot.json).

Các artifact chính liên quan đến vai trò A:

- [`.gitignore`](../.gitignore) — Quy tắc loại trừ token, SQLite và thư mục checkpoint khỏi Git.
- [`work/input_check.json`](../work/input_check.json) — Biên bản xác minh SHA-256 cho 15/15 file đầu vào.
- [`work/handoff.json`](../work/handoff.json) & [`work/gold_context.json`](../work/gold_context.json) — Handoff fallback từ Lab 3 (`9,710` Silver, `20` Gold) và bối cảnh kiểm chứng.
- [`work/lock_receipt.json`](../work/lock_receipt.json) — Biên lai khóa `decision_code_sha256`, `policy_id` và `handoff_sha256`.
- [`work/stream_run_first.json`](../work/stream_run_first.json), [`work/stream_run_restart.json`](../work/stream_run_restart.json), [`work/stream_run_replay.json`](../work/stream_run_replay.json) — Kết quả 3 lần chạy Spark 4.0.1 (`T3`) cùng [`stream_progress_first.json`](../work/stream_progress_first.json), [`stream_progress_restart.json`](../work/stream_progress_restart.json), [`stream_progress_replay.json`](../work/stream_progress_replay.json).
- [`work/G01.json`](../work/G01.json), [`work/G03.json`](../work/G03.json), [`work/G04.json`](../work/G04.json) — Bằng chứng 3 negative probe của Thành viên A.
- [`work/final_snapshot.json`](../work/final_snapshot.json) & [`work/ta_anchor.json`](../work/ta_anchor.json) — Trạng thái cuối cùng từ Action Server dùng chung (600 decisions, 3 tickets, 670 audit entries).

#### Bảng 1 — Kết quả kiểm tra đầu vào & khóa chính sách (`T1` / Sandbox Lock)

| Hạng mục | Kết quả đo được |
|---|---|
| Số file xác minh trong manifest | `15 / 15` (SHA-256 manifest `1a4a8475...`) |
| Nguồn kế thừa Lab 3 | `course-fallback` (`Lab3-TA-Reference.zip`, `9,710` dòng Silver, `20` nhóm Gold) |
| Mốc thời gian tối đa lịch sử | `event_time_utc <= 2026-02-06T01:40:00Z`, `ingest_time_utc <= 2026-02-06T01:41:00Z` (< `2026-02-09T00:00:00Z`) |
| Khớp mã băm `decision_impl.py` | `aef5159cd847...` khớp đồng nhất giữa code, `candidate_policy.json` và `lock_receipt.json` |

#### Bảng 2 — Kiểm chứng 3 lần chạy Spark Structured Streaming (`T3`)

| Lần chạy (`--label`) | Checkpoint | `query_id` | `new_decisions` | `replays` | `wall_seconds` | Kết luận |
|---|---|---|---:|---:|---:|---|
| `first` | `work/checkpoint-1` (mới) | `c2004f68-...` | `600` (3 × 200) | `0` | `16.46 s` | Đọc đủ 3 file CSV, tạo 600 quyết định mới |
| `restart` | `work/checkpoint-1` (giữ nguyên) | `c2004f68-...` | `0` (0 batch) | `0` | `9.61 s` | Checkpoint nhận biết không có file mới |
| `replay` | `work/checkpoint-2` (mới) | `aea824c7-...` | `0` | `600` (3 × 200) | `24.43 s` | Spark đọc lại 600 dòng, Server khử trùng bằng `action_key` |

#### Bảng 3 — Kết quả Negative Governance Probes của A (`G01`, `G03`, `G04`)

| Mã | Tên probe | Token sử dụng | Kỳ vọng / Thực tế HTTP | Thông báo lỗi (`error`) | Audit `seq` trên server chung | Trạng thái |
|:---:|---|---|---:|---|---:|:---:|
| `G01` | `bad-token` | Token không hợp lệ | `401` / `401` | `invalid credential` | `seq 608` (`actor: unknown`) | PASS |
| `G03` | `self-review` | `producer.token` (`member-A` có cả role `reviewer`) | `403` / `403` | `self approval prohibited` | `seq 609` (`actor: member-A`) | PASS |
| `G04` | `changed-payload` | `producer.token` (sửa `score` thành `999.000000`) | `409` / `409` | `decision differs from locked rule/data` | `seq 610` (`actor: member-A`) | PASS |

---

### Kết quả và giới hạn

- Toàn bộ chuỗi vận hành từ kiểm tra đầu vào (`15/15` file), khóa mã nguồn, nạp/chạy lại 600 quyết định (giữ nguyên 600 dòng duy nhất: `467` `NORMAL`, `113` `ALERT`, `20` `HOLD`), đến 3 phép thử từ chối `G01`, `G03`, `G04` đều đạt chuẩn và không làm biến đổi trạng thái nghiệp vụ (`outbox` và `tickets` giữ nguyên khi bị từ chối).
- Trên cùng server WSL Ubuntu này, E tiếp tục ghi nhận `G02` (`seq 631–632`) và D thực hiện lại `G05–G11` (`seq 660–670`), hợp nhất toàn bộ 670 bản ghi vào [`final_snapshot.json`](../work/final_snapshot.json) và [`ta_anchor.json`](../work/ta_anchor.json).
- *Giới hạn thực tế:* Hệ thống chạy trong sandbox cục bộ với Spark 4.0.1 `local[2]` và 2 cơ sở dữ liệu SQLite (`control.sqlite`, `receiver.sqlite`), không kết nối cảm biến vật lý hay webhook bên ngoài. Các file `stream_run_*.json` được lưu trữ từ lần chạy Spark 4.0.1 trước đó trên Docker với cùng `policy_id`, trong khi việc nạp 600 dòng lên server WSL dùng chung sử dụng chế độ Python HTTP adapter tương đương dưới cùng mã nguồn và chính sách đã khóa.

---

## Phần 2: Kiểm tra thực hành độc lập (10 điểm)

**Nhiệm vụ kiểm tra độc lập của Role A:** Xác minh chéo tính nhất quán của toàn bộ hợp đồng dữ liệu, khóa policy/hash, 43 unit test và toàn bộ chuỗi audit hợp nhất 670 bản ghi sau khi ghép bài của A, B, C, D và E.

### Kết quả kiểm tra chéo và đối chiếu chuỗi sự kiện

| Kiểm tra độc lập | Điều kiện đạt | Kết quả quan sát thực tế | Trạng thái |
|---|---|---|:---:|
| Unit test toàn nhóm (`tests/`) | Pass toàn bộ test công khai và test từng vai trò | `43 / 43` tests PASS (`test_public`, `test_role_b`, `test_role_c`, `test_audit`) | Đạt |
| Kiểm định `validate_policy` | Khớp baseline, handoff, contract và SHA-256 `decision_impl.py` | Khớp đồng nhất `policy_id = d6f6c098...` và `decision_code_sha256 = aef5159c...` | Đạt |
| Nạp & replay trên server chung | 3 batch đầu `new=200`, 3 batch sau `replayed=200` | Audit `seq 202, 403, 604` (`new=200`); `seq 605–607` (`replayed=200`); tổng giữ đúng 600 quyết định | Đạt |
| Đối chiếu `G01–G04` trong `final_snapshot` | Mọi từ chối ghi `DENIED`, `tickets/outbox` không bị sửa bởi probe | `seq 608` (`G01`), `seq 609` (`G03`), `seq 610` (`G04`), `seq 631–632` (`G02`) hiện diện đủ | Đạt |
| Kiểm định chuỗi băm + Anchor (`verify_audit`) | Khớp 670/670 entry với `ta_anchor.json` | `verify_audit(events, anchor) == True`; kết thúc với `3` ticket phân biệt và `2` `REJECTED` | Đạt |

Lệnh tái lập kiểm tra từ thư mục `Lab4-Student-Starter`:

```powershell
python tools/run_lab.py preflight --trusted-manifest manifests/inputs_convenience.json
python -m unittest discover -s tests -v
python tools/audit_challenge.py --snapshot work/final_snapshot.json --anchor work/ta_anchor.json
```

### Kịch bản Demo 2 phút (Role A)

- **0:00–0:30 — Preflight & Khóa Policy:** Mở [`work/input_check.json`](../work/input_check.json) và [`work/lock_receipt.json`](../work/lock_receipt.json), chỉ ra 15/15 file đã kiểm SHA-256 và `decision_code_sha256` (`aef5159c...`) khớp giữa `decision_impl.py`, `candidate_policy.json` và `lock_receipt.json`.
- **0:30–1:10 — 3 lần chạy Spark (`T3`):** Mở [`work/stream_run_first.json`](../work/stream_run_first.json), [`work/stream_run_restart.json`](../work/stream_run_restart.json) và [`work/stream_run_replay.json`](../work/stream_run_replay.json); giải thích số đếm `600 new` → `0 new` (nhờ `checkpoint-1`) → `0 new / 600 replays` (dù đổi sang `checkpoint-2` mới, server vẫn giữ đúng 600 quyết định).
- **1:10–1:45 — Probes `G01`, `G03`, `G04`:** Mở [`work/G01.json`](../work/G01.json), [`work/G03.json`](../work/G03.json), [`work/G04.json`](../work/G04.json) và đối chiếu trực tiếp với các bản ghi `DENIED` tại `seq 608–610` trong [`work/final_snapshot.json`](../work/final_snapshot.json).
- **1:45–2:00 — An toàn gói nộp & Tổng kết:** Cho xem [`.gitignore`](../.gitignore) chặn `work/sandbox/`, `*.token`, `*.sqlite`, và xác nhận toàn chuỗi audit 670 bản ghi hợp nhất đã qua kiểm định.

---

## Phần 3: Câu hỏi vấn đáp (10 điểm)

### Câu 1 (Câu hỏi cốt lõi Role A)
**Why can external tickets still duplicate despite Spark checkpoints? (Vì sao Spark checkpointing đơn lẻ không thể ngăn việc tạo ticket trùng lặp ở hệ thống bên ngoài?)**

1. **Spark checkpoint chỉ quản lý trạng thái đầu vào bên trong Spark:** Thư mục checkpoint (`checkpoint-1`) chỉ lưu offset/danh sách file nguồn CSV đã đọc và siêu dữ liệu micro-batch của chính Spark query. Nó giúp tránh đọc lại file ở lần `restart` (`0` batch mới), nhưng hoàn toàn không biết hành động HTTP gọi ra Action Server bên ngoài đã ghi vào SQLite hay chưa.
2. **Hai tình huống vẫn gây gửi lại ở phía Producer:**
   - *Crash / lỗi mạng trước khi commit checkpoint:* Trong `foreachBatch`, nếu request HTTP gửi đến server đã thành công nhưng kết nối rớt trước khi Spark kịp ghi commit của batch vào checkpoint, lần chạy kế tiếp Spark sẽ chạy lại đúng batch đó.
   - *Khởi tạo checkpoint mới (kịch bản `replay` với `checkpoint-2`):* Như thực nghiệm `T3`, khi dùng checkpoint mới, Spark đọc lại toàn bộ 600 dòng và gửi lại 3 batch sang `/proposals`.
3. **Cơ chế giải quyết thực tế:** Phía Producer phải tính khóa ngữ nghĩa tất định `make_action_key(team_id, event, policy_id)` (chỉ phụ thuộc nội dung bản ghi, `source_row`, `source_sha256`, `policy_id` — tuyệt đối không chứa `batch_id` hay timestamp), kết hợp bảng `decisions`/`outbox` và **Idempotent Receiver** (khóa chính là `action_key`) ở phía server. Nhờ vậy 600 bản ghi gửi lại ở lần `replay` đều được nhận diện là `replayed: 600`, `new: 0` và không tạo thêm ticket.

---

### Câu 2
**Vì sao phải đóng băng `templates/decision_impl.py` ngay sau `init_sandbox.py`, và vì sao probe `G04` (`changed-payload`) trả về HTTP `409`?**

- `init_sandbox.py` tính `decision_code_sha256` của `templates/decision_impl.py`, tạo danh sách kết quả kỳ vọng (`expected`) cho tập Test theo chính sách đã hiệu chuẩn trên Validation (`1.50`), rồi lưu vào `service_config.json` và `lock_receipt.json`. Nếu sửa code chấm điểm sau bước này, kết quả chạy trên Test sẽ không còn tương ứng với chính sách đã nghiệm thu trên Validation (dễ dẫn tới chỉnh ngưỡng ngầm theo tập Test hoặc lệch hash khi đóng gói bằng `pack_submission.py`).
- Trong probe `G04`, client vẫn dùng `producer.token` hợp lệ nhưng cố tình sửa trường `score` của một bản ghi thành `"999.000000"`. Tại [`src/action_core.py`](../src/action_core.py), hàm `propose()` đối chiếu canonical JSON của từng payload nhận được với `expected` đã khóa trong `service_config.json`; vì không khớp, server từ chối ngay với **HTTP `409`** (`decision differs from locked rule/data`), ghi 1 dòng `DENIED` (`seq 610`) và không ghi đè bản ghi cũ.

---

### Câu 3
**Vì sao `member-A` được cấu hình có cả vai trò `reviewer` trong `init_sandbox.py`, nhưng probe `G03` (`self-review`) vẫn bị chặn với HTTP `403`, và vì sao các lỗi bị từ chối vẫn phải ghi `DENIED` vào chuỗi audit?**

- Trong [`tools/init_sandbox.py`](../tools/init_sandbox.py), tài khoản `producer` (`member-A`) được gán danh sách quyền `["producer", "reviewer", "reader"]`. Do đó kiểm tra RBAC thuần túy (`require(actor, "reviewer")`) không đủ để chặn A tự duyệt đề xuất của chính mình.
- Để đảm bảo **Separation of Duties (tách biệt nhiệm vụ)**, hàm `review()` trong [`src/action_core.py`](../src/action_core.py) kiểm tra trực tiếp `row["proposer"] == actor["id"]`. Vì bản ghi `PENDING` do chính `member-A` tạo ra (`proposer = "member-A"`), server chặn yêu cầu duyệt với **HTTP `403`** (`self approval prohibited`), bất kể `member-A` có giữ vai trò `reviewer` hay không — bắt buộc phải có một thành viên độc lập khác (`member-D`) phê duyệt.
- Mọi lần từ chối (`401` sai token, `403` sai quyền hoặc tự duyệt, `409` sửa payload) đều gọi `self.denied(...)` để nối thêm một entry `DENIED` vào chuỗi băm SHA-256 của bảng `audit` nhằm chống chối bỏ (non-repudiation) và giúp kiểm toán viên phát hiện các hành vi dò quyền, giả mạo hoặc can thiệp trái phép dù trạng thái nghiệp vụ (`decisions`, `outbox`, `tickets`) không hề bị thay đổi.

---

**Trần Anh Tuấn — MSSV: 24022484 — Role A**

**Trạng thái hoàn thiện:** toàn bộ bước `preflight`, khóa sandbox/policy trên WSL Ubuntu, kiểm chứng 3 lần Spark/replay (`600` bản ghi duy nhất), các probe `G01`/`G03`/`G04` (`seq 608–610`) và kiểm tra chéo toàn chuỗi audit hợp nhất 670 bản ghi đã có đầy đủ bằng chứng; kịch bản demo 2 phút và phần trả lời vấn đáp đã sẵn sàng.
