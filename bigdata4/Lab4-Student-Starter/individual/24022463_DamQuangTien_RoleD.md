# BÁO CÁO CÁ NHÂN — INDIVIDUAL ASSESSMENT

**Học phần:** Cloud-Native Big Data Infrastructure & Governance  
**Bài thực hành:** Lab 4 — Decision Support & Data-Driven Action

| Thông tin | Nội dung |
|---|---|
| Họ và tên | Đàm Quang Tiến |
| MSSV | 24022463 |
| Vai trò | Role D — Semantic Action Key, Independent Review & Idempotent Fault Recovery |
| Sandbox Token | `reviewer.token` (`member-D`, roles `["reviewer", "reader"]`) và `operator.token` (`sim-operator`, roles `["owner", "dispatcher", "reader"]`) |
| Nhiệm vụ chính | Cài đặt `make_action_key` trong `templates/decision_impl.py` (`T3`); thực thi negative probes `G05` (`short-reason`), `G06` (`nonalert-review`); kiểm thử `G07`, rà soát độc lập 5 cảnh báo `G08` (`3 APPROVED` + `2 REJECTED`); mô phỏng tạm dừng (`G09`), lỗi sau commit HTTP 503 (`G10`) và phục hồi lũy đẳng (`G11`); xuất cặp `final_snapshot.json` và `ta_anchor.json` hợp nhất |
| Nhiệm vụ chéo | Đối chiếu 5 dòng cảnh báo Test với dữ liệu CSV nguồn (`test_source.csv` & `part-001/002.csv`) và SHA-256; tái thực thi và kiểm chứng trạng thái `G05–G11` trên Action Server dùng chung của nhóm (`work/role_d/runtime_verification.json`); đối chiếu chuỗi audit `seq 659 -> 670` |
| Nhóm thực hiện | `bd-g10` / `team-01` |
| Commits chính | `e20f14d` (`e20f14da71dbadae3c3adb6bc5cfc861817203eb` — `lab 4 phần D`), `7e4c9a8` (`7e4c9a8efa19fefe971da684c678e88ee44e6cea` — `dispatch đủ 3 ticket và bàn giao snapshot, anchor`) |
| Môi trường chạy | Docker Spark 4.0.1 `local[2]` + Python 3.11.18 (lượt T3 lưu trữ) & client Python 3.11+ trên Windows gọi HTTP tới Action Server dùng chung của nhóm (WSL Ubuntu, 2 SQLite DB độc lập `control.sqlite` và `receiver.sqlite`) |
| Locked Policy ID | `d6f6c09805b027415068f1a747f36ad51b6fdc57d0ebfaf11e40d34fdaa73b85` (`threshold = 1.50`) |
| Decision Code SHA-256 | `aef5159cd84701151d1b07a68451298ea5482dc618442e7e0c581b85c85c03cc` |
| Test Source CSV SHA-256 | `7ba71d62d9e1f371ce952eb62ff465ed45f246c83bf13be5b7231ec70ba1e82d` (`data/event_sources/test_source.csv`) |
| Shared Audit Anchor | `count = 670`, `last_hash = 2e6e24a041c0ef93efcf072fde007b2fe79916984d4f586f3d794b4360721852` (khởi đầu phiên Role D tại `seq = 659`, tail hash `f878600f99c08608a89c1b1446320d03555dafb88afc6ec6d7819566a5a826eb`) |

---

## Phần 1: Đóng góp kỹ thuật (10 điểm)

### Trước khi thực hiện

Sau khi baseline lịch sử (`T1`) và hiệu chuẩn ngưỡng `1.50` trên Validation (`T2`) được chốt và khóa mã băm, hệ thống phải chuyển các cảnh báo hợp lệ trên tập Test (600 dòng từ `part-000..002.csv`) thành phiếu kiểm tra cảm biến sandbox `INSPECT_SENSOR` có kiểm soát. Quá trình thực thi hành động phân tán đối mặt với ba rủi ro kỹ thuật cốt lõi:

1. **Khóa định danh hành động không tất định:** Nếu khóa quyết định (`decision_id` / `action_key`) phụ thuộc vào `batch_id`, thư mục `checkpoint`, thứ tự đọc hoặc thời gian chạy, thì việc replay luồng Spark qua checkpoint mới (`checkpoint-2`) hoặc gửi lại do rớt mạng sẽ sinh ra khóa mới, làm vô hiệu hóa cơ chế chống trùng ở cả `control.sqlite` lẫn `receiver.sqlite`.
2. **Thiếu rào chắn Human-in-the-Loop và kiểm soát trạng thái duyệt:** Hệ thống không được phép tự động cấp ticket trước khi có người rà soát độc lập (`G07`), không chấp nhận lý do duyệt sơ sài dưới 8 ký tự (`G05`), không cho phép duyệt lại các bản ghi `NORMAL` hoặc `HOLD` vốn đang ở trạng thái `RECORDED` bất biến (`G06`), và phải cho phép chủ sở hữu tạm dừng khẩn cấp việc phát hành (`G09`).
3. **Lỗi mất xác nhận sau khi Receiver đã commit (Post-Commit ACK Failure):** Do bảng `outbox`/`decisions` nằm trong `control.sqlite` còn bảng `tickets` nằm trong `receiver.sqlite` (hai cơ sở dữ liệu độc lập, không thể dùng một giao dịch SQLite chung), việc ghi nhận ticket thành công ở phía nhận rồi gặp lỗi `HTTP 503` trước khi cập nhật `DELIVERED` ở phía gửi (`G10`) sẽ khiến phía gửi gửi lại công việc đó khi retry (`G11`). Nếu phía nhận không đối chiếu idempotency theo `action_key`, cùng một cảnh báo sẽ sinh ra ticket thứ hai.

Vai trò của tôi (Thành viên D — Đàm Quang Tiến) là cài đặt hàm khóa ngữ nghĩa `make_action_key`, kiểm chứng đối chiếu 5 bản ghi Test với dữ liệu CSV gốc, thực hiện toàn bộ chuỗi kiểm thử quản trị và phục hồi sự cố `G05–G11` trên Action Server dùng chung của nhóm, và xuất cặp snapshot/anchor cuối cùng bàn giao cho Role E.

---

### Công việc đã làm

- **Cài đặt khóa ngữ nghĩa tất định `make_action_key` (`T3`):**
  - Hoàn thiện hàm `make_action_key(team_id, event, policy_id)` trong [`templates/decision_impl.py`](../templates/decision_impl.py) (đã được khóa SHA-256 `aef5159cd84701151d1b07a68451298ea5482dc618442e7e0c581b85c85c03cc`): băm SHA-256 chuỗi UTF-8 JSON (`ensure_ascii=False`, `separators=(",", ":")`, ép kiểu `int(event["source_row"])`) của đúng 6 trường ngữ nghĩa; tuyệt đối không đưa `batch_id`, checkpoint hay `datetime.now()` vào khóa:

```python
def make_action_key(team_id: str, event: dict, policy_id: str) -> str:
    key_fields = [
        team_id,
        event["source_object"],
        int(event["source_row"]),
        event["source_sha256"],
        event["record_id"],
        policy_id,
    ]
    payload = json.dumps(key_fields, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
```

  - Đồng thời ở commit `e20f14d`, tôi xử lý tuần tự hóa `StreamingQueryProgress` trong [`tools/stream_decisions.py`](../tools/stream_decisions.py) (`[json.loads(update.json) for update in query.recentProgress]`) để xuất hợp lệ các tệp `work/stream_progress_*.json` khi chạy Spark 4.0.1 `local[2]` trong Docker.

- **Thực thi Negative Probes của Role D (`G05`, `G06`) bằng `reviewer.token` (`member-D`):**
  - Chạy `probe_governance.py short-reason` (`G05`, gửi lý do `"ok"` dài 2 ký tự) -> máy chủ trả **HTTP `400`** (`boolean approve and reason >=8 characters required`), ghi vào [`work/G05.json`](../work/G05.json); trạng thái `decisions`, `outbox` và `tickets` không đổi.
  - Chạy `probe_governance.py nonalert-review` (`G06`, thử duyệt bản ghi có tuyến `NORMAL` hoặc `HOLD`) -> máy chủ trả **HTTP `409`** (`not pending; review is immutable`), ghi vào [`work/G06.json`](../work/G06.json); trạng thái nghiệp vụ giữ nguyên.

- **Kiểm tra trước phê duyệt (`G07`) & Rà soát độc lập 5 cảnh báo (`G08`):**
  - Sử dụng `operator.token` (`sim-operator`) chạy `dispatch` trước khi có bất kỳ phê duyệt nào -> nhận **HTTP `200`** với `delivered: 0, receiver_deduplicated: 0` ([`work/before_approval.json`](../work/before_approval.json)); `outbox` và `tickets` đều rỗng.
  - Chụp trạng thái đầu phiên dùng chung vào [`work/pre_review.json`](../work/pre_review.json) và [`work/role_d/initial_state.json`](../work/role_d/initial_state.json): `600` quyết định (`487 RECORDED`, `113 PENDING`), `0` outbox, `0` ticket, `659` bản ghi audit (`tail_hash = f878600f...`).
  - Dùng `reviewer.token` (`member-D`, tách biệt hoàn toàn với `proposer = member-A`), đối chiếu từng bản ghi với [`data/event_sources/test_source.csv`](../data/event_sources/test_source.csv) và các phần Test (`part-001.csv`, `part-002.csv`), rồi rà soát 5 cảnh báo phân biệt (`seq 660–664`):
    - **3 `APPROVED`:** chọn 3 cảnh báo có điểm bất thường cao nhất trong hàng đợi 113 alert, trải đều trên 3 cảm biến/3 zone và bao quát cả hai phía (1 đột biến giảm nhiệt độ + 2 đột biến tăng nhiệt độ).
    - **2 `REJECTED`:** chọn 2 cảnh báo có điểm thấp nhất toàn hàng đợi (`1.504114` và `1.514232`, sát ngưỡng đóng băng `1.50`) để theo dõi thủ công trong giới hạn tối đa 3 ticket của bài lab.
    - Tất cả 5 lý do dài `139–175` ký tự (`>= 8`), ghi kết quả vào [`work/review_01.json`](../work/review_01.json) .. [`work/review_05.json`](../work/review_05.json).

- **Mô phỏng tạm dừng, lỗi HTTP 503 sau commit & phục hồi lũy đẳng (`G09–G11`):**
  - Chuyển sang `operator.token`, gọi `pause` (`seq 665`, [`work/paused.json`](../work/paused.json)) -> thử `dispatch` bị chặn ngay với **HTTP `409`** (`dispatch paused`, [`work/blocked.json`](../work/blocked.json)); gọi `resume` (`seq 666`, [`work/resumed.json`](../work/resumed.json)).
  - Chạy `dispatch --fail-after-effect` (`G10`): Receiver commit ticket đầu tiên (`TICKET-53f7d9f38eace65d` lúc `2026-11-29T15:08:14.104613+00:00`), hệ thống ghi sự kiện `FAULT_AFTER_EFFECT` (`seq 667`) rồi ngắt trước ACK với **HTTP `503`** ([`work/failure.json`](../work/failure.json)), khiến cả 3 job trong `outbox` vẫn ở trạng thái `PENDING`.
  - Chạy retry `dispatch` (`G11a`, [`work/recovered.json`](../work/recovered.json)): **HTTP `200`**, `delivered: 3`, `receiver_deduplicated: 1` (`seq 668–670`); Receiver tái sử dụng ticket đã commit ở `G10` và cấp thêm 2 ticket còn lại -> tổng đúng **3 ticket phân biệt** (không phải 4).
  - Chạy lặp `dispatch` (`G11b`, [`work/repeated.json`](../work/repeated.json)): **HTTP `200`**, `delivered: 0, receiver_deduplicated: 0` vì `outbox` không còn job `PENDING`.
  - Xuất trạng thái cuối [`work/final_snapshot.json`](../work/final_snapshot.json) và neo kiểm toán [`work/ta_anchor.json`](../work/ta_anchor.json) (`count = 670`, `last_hash = 2e6e24a0...`) cùng biên bản tổng hợp [`work/role_d/runtime_verification.json`](../work/role_d/runtime_verification.json).

---

#### Bảng 1 — Chi tiết 5 cảnh báo được rà soát độc lập (`G08`, `audit seq 660–664`)

| `record_id` | Cảm biến / Site | Nguồn & dòng CSV | Nhiệt độ (`median_c`) | `score` | `decision_id` (tiền tố) | Quyết định | Ticket cấp | Bằng chứng & `audit seq` |
|---|---|---|---|---:|---|---|---|---|
| `L4T000461` | `S01` / `zone-1` | `part-002.csv` · row `461` | `5.81 °C` (`22.10 °C`) | `5.493727` | `53f7d9f38eace65d` | `APPROVED` (cold drop) | `TICKET-53f7d9f38eace65d` | [`review_01.json`](../work/review_01.json) · `seq 660` (139 ký tự) |
| `L4T000231` | `S11` / `zone-3` | `part-001.csv` · row `231` | `38.72 °C` (`23.10 °C`) | `5.267773` | `f0d7b36c396e864e` | `APPROVED` (hot spike) | `TICKET-f0d7b36c396e864e` | [`review_02.json`](../work/review_02.json) · `seq 661` (140 ký tự) |
| `L4T000217` | `S17` / `zone-4` | `part-001.csv` · row `217` | `38.55 °C` (`23.70 °C`) | `5.008094` | `dde210322b5997e8` | `APPROVED` (hot spike) | `TICKET-dde210322b5997e8` | [`review_03.json`](../work/review_03.json) · `seq 662` (140 ký tự) |
| `L4T000340` | `S20` / `zone-4` | `part-001.csv` · row `340` | `26.46 °C` (`22.00 °C`) | `1.504114` | `596ca0c22180bce0` | `REJECTED` (`+0.004114` > ngưỡng) | `null` | [`review_04.json`](../work/review_04.json) · `seq 663` (175 ký tự) |
| `L4T000548` | `S08` / `zone-2` | `part-002.csv` · row `548` | `18.31 °C` (`22.80 °C`) | `1.514232` | `2b94eeaeb77804e8` | `REJECTED` (`+0.014232` > ngưỡng) | `null` | [`review_05.json`](../work/review_05.json) · `seq 664` (175 ký tự) |

#### Bảng 2 — Ma trận chuyển trạng thái kiểm thử `G05–G11` trên Action Server dùng chung

| Mã | Thao tác kiểm thử | Token / Actor | HTTP | `decisions` & `outbox` sau bước | Receiver `tickets` | `audit seq` | Tệp bằng chứng |
|:---:|---|---|---:|---|---:|---|---|
| `G05` | `short-reason` (`"ok"`) | `reviewer.token` (`member-D`) | `400` | Không đổi trạng thái | `0` | — (bị chặn validate) | [`work/G05.json`](../work/G05.json) |
| `G06` | `nonalert-review` (`NORMAL`/`HOLD`) | `reviewer.token` (`member-D`) | `409` | Không đổi (`RECORDED` bất biến) | `0` | — (bị chặn bất biến) | [`work/G06.json`](../work/G06.json) |
| `G07` | `dispatch` trước khi duyệt | `operator.token` (`sim-operator`) | `200` | `487 RECORDED`, `113 PENDING`; `0` outbox | `0` | `659` (tail `f878600f...`) | [`work/before_approval.json`](../work/before_approval.json) |
| `G08` | Duyệt 3 `yes` + 2 `no` | `reviewer.token` (`member-D`) | `200` | `108 PENDING`, `3 APPROVED`, `2 REJECTED`; `3` outbox `PENDING` | `0` | `660–664` | [`work/review_01.json`](../work/review_01.json) .. [`review_05.json`](../work/review_05.json) |
| `G09` | `pause` -> `dispatch` -> `resume` | `operator.token` (`sim-operator`) | `409` (lúc pause) | `paused: true -> false`; `3` outbox `PENDING` | `0` | `665` (`PAUSE`), `666` (`RESUME`) | [`work/paused.json`](../work/paused.json), [`blocked.json`](../work/blocked.json), [`resumed.json`](../work/resumed.json) |
| `G10` | `dispatch --fail-after-effect` | `operator.token` (`sim-operator`) | `503` | Cả `3` outbox vẫn `PENDING`, `3` decision vẫn `APPROVED` | `1` (`TICKET-53f7d9f38eace65d`) | `667` (`FAULT_AFTER_EFFECT`) | [`work/failure.json`](../work/failure.json) |
| `G11a` | `dispatch` retry phục hồi | `operator.token` (`sim-operator`) | `200` | `delivered=3, dedup=1`; `3` outbox `DELIVERED`, `3` `DISPATCHED` | `3` (giữ nguyên ticket cũ) | `668–670` (`DISPATCHED`) | [`work/recovered.json`](../work/recovered.json) |
| `G11b` | `dispatch` lặp lại | `operator.token` (`sim-operator`) | `200` | `delivered=0, dedup=0`; `0` outbox `PENDING` | `3` (không đổi) | giữ `670` | [`work/repeated.json`](../work/repeated.json) |

#### Bảng 3 — Đối chiếu 3 ticket cuối cùng trong `receiver.sqlite` sau phục hồi (`G10 -> G11`)

| Thứ tự xử lý (`ORDER BY o.id`) | `decision_id` / `outbox.id` | `ticket_id` | `record_id` | `payload_hash` (tiền tố) | `created_utc` (Receiver) | `receiver_deduplicated` | `audit seq` |
|---|---|---|---|---|---|---|---|
| 1 | `53f7d9f38eace65d8cf5a38f8e66e56c9dc905a98d9cfa90fa0a51c349138368` | `TICKET-53f7d9f38eace65d` | `L4T000461` | `ea75de0c67b78d72...` | `2026-11-29T15:08:14.104613+00:00` (commit từ `G10`) | `true` (tái sử dụng) | `668` |
| 2 | `dde210322b5997e81eae081e9aef373a33f1bbc7e4eda5e1bae97145d4ed175b` | `TICKET-dde210322b5997e8` | `L4T000217` | `b789e579753f17ec...` | `2026-11-29T15:08:14.994482+00:00` (tạo mới ở `G11a`) | `false` | `669` |
| 3 | `f0d7b36c396e864e2ae6114df54f4a5b764a50c0a27624d096df5d028b31a26c` | `TICKET-f0d7b36c396e864e` | `L4T000231` | `a41491bb0fbb6e01...` | `2026-11-29T15:08:15.117273+00:00` (tạo mới ở `G11a`) | `false` | `670` |

**Các artifact chính liên quan đến Role D:**

- [`templates/decision_impl.py`](../templates/decision_impl.py) — Cài đặt `make_action_key` (SHA-256 hợp nhất `aef5159cd847...`).
- [`tools/stream_decisions.py`](../tools/stream_decisions.py) — Bản sửa tuần tự hóa `StreamingQueryProgress` sang JSON trong `work/stream_progress_*.json`.
- [`work/role_d/initial_state.json`](../work/role_d/initial_state.json) & [`work/pre_review.json`](../work/pre_review.json) — Ảnh chụp trạng thái máy chủ dùng chung trước khi rà soát (`600` decisions, `113 PENDING`, `0` tickets, `659` audit entries).
- [`work/role_d/runtime_verification.json`](../work/role_d/runtime_verification.json) — Biên bản kiểm chứng nguồn CSV gốc, lý do duyệt và chuỗi chuyển trạng thái `G05–G11`.
- [`work/role_d/DEMO.md`](../work/role_d/DEMO.md) — Đề cương kịch bản demo 2 phút của Thành viên D.
- [`work/G05.json`](../work/G05.json), [`work/G06.json`](../work/G06.json) — Bằng chứng 2 negative probe `short-reason` (`400`) và `nonalert-review` (`409`).
- [`work/before_approval.json`](../work/before_approval.json) — Bằng chứng `G07` (`delivered: 0`).
- [`work/review_01.json`](../work/review_01.json) .. [`work/review_05.json`](../work/review_05.json) — Bằng chứng `G08` (`3 APPROVED` + `2 REJECTED`).
- [`work/paused.json`](../work/paused.json), [`work/blocked.json`](../work/blocked.json), [`work/resumed.json`](../work/resumed.json) — Bằng chứng `G09` (`HTTP 409` khi tạm dừng).
- [`work/failure.json`](../work/failure.json), [`work/recovered.json`](../work/recovered.json), [`work/repeated.json`](../work/repeated.json) — Bằng chứng `G10` (`HTTP 503`) và `G11` (`delivered=3, receiver_deduplicated=1`, sau đó `delivered=0`).
- [`work/final_snapshot.json`](../work/final_snapshot.json) & [`work/ta_anchor.json`](../work/ta_anchor.json) — Trạng thái cuối cùng và anchor `count=670` bàn giao cho Role E.

---

### Kết quả và giới hạn

- Toàn bộ quy trình của Role D đạt chuẩn KPI scorecard `T3–T4`: `make_action_key` tất định cho `600/600` bản ghi Test, `G05` (`400`) và `G06` (`409`) không làm biến đổi trạng thái nghiệp vụ, `G07` giao `0` ticket, `G08` chốt `3 APPROVED` + `2 REJECTED` với lý do định lượng đối chiếu từ nguồn gốc, `G09` chặn phát hành khi tạm dừng, và `G10 -> G11` phục hồi thành công từ lỗi `HTTP 503` mà vẫn giữ đúng **3 ticket phân biệt** (`receiver_deduplicated = 1`).
- Chuỗi audit từ điểm bắt đầu phiên của D (`seq 659`) tới kết thúc (`seq 670`) nối liên tục vào [`final_snapshot.json`](../work/final_snapshot.json) và [`ta_anchor.json`](../work/ta_anchor.json), sau đó vượt qua `4/4` phép thử `audit_challenge.py` (`G12`) do Role E kiểm định.
- *Giới hạn thực tế:* Mọi phiếu `INSPECT_SENSOR` chỉ là bản ghi mô phỏng trong `receiver.sqlite` (không kết nối cảm biến vật lý, không gửi email/webhook thật). Số lượng duyệt ở `G08` giới hạn 3 phiếu được duyệt trong tổng số `113` cảnh báo `ALERT` theo phạm vi kịch bản kiểm thử của bài thực hành (`108` cảnh báo còn lại giữ trạng thái `PENDING`). Ba tệp `work/stream_run_*.json` lưu chứng cứ Spark 4.0.1 `local[2]` từ Docker trên cùng `policy_id`, trong khi thao tác `G05–G11` thực hiện trực tiếp qua HTTP trên Action Server dùng chung của nhóm.

---

## Phần 2: Kiểm tra thực hành độc lập (10 điểm)

**Nhiệm vụ kiểm tra độc lập của Role D:** Đối chiếu chéo trực tiếp 5 bản ghi cảnh báo Test từ dữ liệu CSV nguồn (`test_source.csv` và `part-001/002.csv`), tính lại `make_action_key` và điểm bất thường `Decimal`, đồng thời kiểm chứng chuyển trạng thái `G05–G11` và chuỗi audit `seq 659 -> 670` trên Action Server dùng chung.

### Kết quả kiểm tra chéo và đối chiếu độc lập

| Kiểm tra độc lập | Điều kiện đạt | Kết quả quan sát thực tế | Trạng thái |
|---|---|---|:---:|
| Unit test toàn bộ & test khóa ngữ nghĩa (`tests/`) | Pass toàn bộ test dưới Python 3.11+ (gồm `test_key_repeat`, `test_key_policy`) | `43 / 43` tests PASS trong `0.018s` (chạy bằng `py -3.11`) | Đạt |
| Đối chiếu `make_action_key` trên 5 cảnh báo & 600 Test rows | Khớp tuyệt đối giữa hàm `templates/decision_impl.py` và `decision_id` trên server | `5 / 5` `key_match = True` (và đồng nhất với `600 / 600` quyết định trong `final_snapshot.json`) | Đạt |
| Đối chiếu dữ liệu nguồn CSV gốc & điểm `Decimal` | Khớp `record_id`, `source_row`, `temperature_c`, SHA-256 `test_source.csv` và điểm `ROUND_HALF_UP` | `5 / 5` dòng khớp [`test_source.csv`](../data/event_sources/test_source.csv) (`7ba71d62...`); điểm tính lại khớp 6 chữ số thập phân | Đạt |
| Xác minh chuyển trạng thái `G05–G11` (`initial_state` -> `final_snapshot`) | `G05/G06` không đổi state; `G07=0`; `G08=3/2`; `G09=409`; `G10=503` (1 ticket, 3 pending); `G11=3` ticket | Khớp 100% trong [`work/role_d/runtime_verification.json`](../work/role_d/runtime_verification.json) | Đạt |
| Xác minh chuỗi audit hợp nhất & tamper challenge (`G12`) | `seq 659 -> 670` nối mạch băm SHA-256 khớp `ta_anchor.json` | `4 / 4` cases PASS trong [`work/audit_challenge.json`](../work/audit_challenge.json) (`count = 670`) | Đạt |
| Kiểm tra đóng băng mã nguồn & đóng gói | `decision_code_sha256` khớp giữa code, `candidate_policy.json` và `lock_receipt.json` | `aef5159cd847...` khớp đồng nhất; `pack_submission.py` không có warning | Đạt |

Lệnh tái lập kiểm tra từ thư mục `Lab4-Student-Starter` (lưu ý dùng Python 3.11+ vì `datetime.fromisoformat` cần phân tích hậu tố `Z` của UTC ISO-8601):

```powershell
py -3.11 -m unittest discover -s tests -v
py -3.11 tools/audit_challenge.py --snapshot work/final_snapshot.json --anchor work/ta_anchor.json
```

### Kịch bản Demo 2 phút (Role D)

- **0:00–0:25 — Khóa ngữ nghĩa `make_action_key`:** Mở `make_action_key` trong [`templates/decision_impl.py`](../templates/decision_impl.py), chỉ ra 6 thành phần cấu thành khóa (`team_id`, `source_object`, `int(source_row)`, `source_sha256`, `record_id`, `policy_id`) và nhấn mạnh việc loại trừ hoàn toàn `batch_id`, checkpoint hay đồng hồ hệ thống để bảo đảm cùng một quan sát dưới cùng policy luôn sinh cùng một khóa.
- **0:25–0:45 — Tác dụng khử trùng khi Spark Replay (`T3`):** Mở [`work/stream_run_first.json`](../work/stream_run_first.json), [`work/stream_run_restart.json`](../work/stream_run_restart.json) và [`work/stream_run_replay.json`](../work/stream_run_replay.json), giải thích các con số `600 new / 0 replay` -> `0 new / 0 replay` (`checkpoint-1`) -> `0 new / 600 replays` (`checkpoint-2` mới nhưng server vẫn giữ 600 quyết định duy nhất nhờ `action_key`).
- **0:45–1:15 — Rà soát độc lập `G08` & truy vết nguồn:** Mở [`work/role_d/runtime_verification.json`](../work/role_d/runtime_verification.json), truy vết `L4T000461` từ dòng `461` của `test_source.csv` / `part-002.csv` (`S01`, `5.81 °C`, `score = 5.493727`), qua phê duyệt độc lập của `member-D` (`seq 660`) tới `TICKET-53f7d9f38eace65d`, đồng thời chỉ ra 1 trong 2 bản ghi `REJECTED` sát ngưỡng (`L4T000340`, `score = 1.504114`).
- **1:15–2:00 — Lỗi sau commit `HTTP 503` & Phục hồi lũy đẳng (`G10–G11`):** Đối chiếu [`work/failure.json`](../work/failure.json), [`work/recovered.json`](../work/recovered.json) và [`work/repeated.json`](../work/repeated.json) cùng trạng thái chi tiết trong `runtime_verification.json`: chỉ rõ tại thời điểm `HTTP 503` (`G10`), `receiver.sqlite` đã commit 1 ticket (`TICKET-53f7d9f38eace65d` lúc `15:08:14.104613+00:00`) trong khi 3 job ở `outbox` vẫn `PENDING`; khi retry (`G11a`), Receiver đối chiếu `id = action_key` để tái sử dụng ticket đó (`receiver_deduplicated = 1`), hoàn thành đúng `3` ticket phân biệt, và lần gọi lặp (`G11b`) trả `delivered = 0`.

---

## Phần 3: Câu hỏi vấn đáp (10 điểm)

### Câu 1 (Câu hỏi cốt lõi Role D)
**Why does Transactional Outbox still require an Idempotent Receiver? (Vì sao Transactional Outbox vẫn bắt buộc phải có Idempotent Receiver?)**

1. **Ranh giới giao dịch cục bộ của Transactional Outbox:** Trong [`src/action_core.py`](../src/action_core.py), hàm `review()` dùng một giao dịch SQLite duy nhất trên `control.sqlite` (`with self.control() as conn:`) để đồng thời cập nhật `decisions.status = 'APPROVED'`, chèn bản ghi `PENDING` vào bảng `outbox`, và ghi `audit`. Điều này chỉ bảo đảm **không mất công việc cần gửi** (không bao giờ có tình huống đã duyệt nhưng quên ghi outbox), nhưng hoàn toàn không tạo được giao dịch phân tán hai pha giữa hai cơ sở dữ liệu tách biệt là `control.sqlite` (bên gửi) và `receiver.sqlite` (bên nhận).
2. **Khoảng hở "sau commit bên nhận, trước ACK bên gửi":** Trong hàm `dispatch()`, với mỗi job `PENDING`, server thực hiện theo thứ tự:
   - Mở giao dịch trên `receiver.sqlite` và ghi ticket vào bảng `tickets` (dòng 277–291).
   - Sau đó mới cập nhật `outbox.status = 'DELIVERED'` và `decisions.status = 'DISPATCHED'` trên `control.sqlite` (dòng 307–326).
   - Khi mô phỏng lỗi bằng `--fail-after-effect` (`G10`), ngoại lệ **HTTP `503`** được ném ra ngay giữa hai bước này: `TICKET-53f7d9f38eace65d` đã commit vĩnh viễn trong `receiver.sqlite`, nhưng cả 3 job trong `outbox` ở `control.sqlite` vẫn giữ nguyên trạng thái `PENDING`.
3. **Vai trò bắt buộc của Idempotent Receiver khi thử lại (`G11`):** Khi `operator` chạy lại `dispatch` (`recovered.json`), phía gửi thấy cả 3 job vẫn `PENDING` nên gửi lại từ job đầu tiên (`53f7d9f38eace65d...`). Nhờ bảng `tickets` đặt khóa chính `id TEXT PRIMARY KEY` bằng chính `action_key` và kiểm tra `SELECT * FROM tickets WHERE id = ?` cùng `payload_hash`, `receiver.sqlite` phát hiện bản ghi đã tồn tại (`receiver_deduplicated = 1`), không tạo ticket mới mà trả lại `TICKET-53f7d9f38eace65d` có sẵn để `outbox` hoàn tất cập nhật `DELIVERED`. Kết quả cuối cùng giữ chính xác **3 ticket phân biệt** chứ không bị nhân lên thành 4.

---

### Câu 2
**Vì sao `make_action_key` chỉ dùng 6 trường ngữ nghĩa `[team_id, source_object, int(source_row), source_sha256, record_id, policy_id]` mà tuyệt đối không đưa `batch_id`, `checkpoint` hay thời gian thực thi vào khóa, và hệ thống xử lý thế nào nếu cùng một `action_key` bị gửi lại với payload khác?**

- **Tính bất biến theo ngữ nghĩa nghiệp vụ:** Khóa hành động chỉ phản ánh *đối tượng sự kiện gốc* (`source_object`, `int(source_row)` chuẩn hóa kiểu số nguyên, `source_sha256`, `record_id`), *đơn vị vận hành* (`team_id`) và *phiên bản chính sách áp dụng* (`policy_id`). Nếu đưa `batch_id`, đường dẫn `checkpoint-1`/`checkpoint-2` hay `datetime.now()` vào khóa, mỗi lần chạy lại (`replay`) hoặc gửi lại sau sự cố sẽ băm ra một `decision_id` hoàn toàn khác — vô hiệu hóa cả bước khử trùng tại `propose()` lẫn Idempotent Receiver tại `dispatch()`. Ngược lại, đưa `policy_id` vào khóa giúp cô lập rành mạch khi nhóm đổi ngưỡng/chính sách hợp lệ ở các phiên bản khác nhau.
- **Chống xung đột payload khi tái sử dụng khóa:** Trong [`src/action_core.py`](../src/action_core.py), cả hai đầu đều lưu kèm `payload_hash = digest(item)`:
  - Ở `propose()` (dòng 152–156): nếu `decision_id` đã tồn tại nhưng `existing[0] != payload_hash`, server từ chối ngay với **HTTP `409`** (`key reused with changed payload`) — bên cạnh lớp kiểm tra `expected` đã khóa ở dòng 135–140.
  - Ở `dispatch()` (dòng 282–284): nếu `tickets.id` đã tồn tại trong `receiver.sqlite` nhưng `existing["payload_hash"] != job["payload_hash"]`, Receiver từ chối với **HTTP `409`** (`receiver payload conflict`), ngăn việc dùng lại ticket cũ cho một nội dung hành động đã bị sửa đổi.

---

### Câu 3
**Các kiểm tra `G05` (`short-reason`, HTTP 400), `G06` (`nonalert-review`, HTTP 409), `G09` (`pause`, HTTP 409) và bất biến phê duyệt tại `dispatch()` bảo vệ ranh giới quản trị (Governance) như thế nào?**

- **`G05` (`short-reason` -> HTTP `400`):** Hàm `review()` yêu cầu `len(reason.strip()) >= 8`, buộc người rà soát phải để lại lý do cụ thể (như `S01`, nhiệt độ, điểm bất thường, cơ sở duyệt/từ chối) thay vì bấm duyệt qua loa kiểu `"ok"`.
- **`G06` (`nonalert-review` -> HTTP `409`):** Chỉ các bản ghi `ALERT` đang ở trạng thái `PENDING` mới được phép rà soát; mọi bản ghi `NORMAL` hoặc `HOLD` khi nạp vào đã có trạng thái `RECORDED` bất biến (`row["status"] != "PENDING"`), bảo đảm người rà soát không thể ép cấp ticket cho sự kiện chưa kích hoạt cảnh báo hoặc không thể sửa lại quyết định đã chốt.
- **`G09` (`pause` -> HTTP `409`):** Chỉ `owner` (`operator.token`) mới có quyền bật/tắt cờ `paused`. Khi hệ thống tạm dừng, mọi lệnh `dispatch` đều bị chặn với HTTP `409` (`dispatch paused`), giữ nguyên 3 job ở `outbox` mà không phát sinh ticket mới — hữu ích khi cần đóng băng vận hành để điều tra sự cố.
- **Bất biến phê duyệt kép tại `dispatch()`:** Ngay cả ở bước phát hành (dòng 273 trong `src/action_core.py`), server vẫn kiểm tra lại điều kiện `job["ds"] != "APPROVED" or not job["reviewer"] or job["reviewer"] == job["proposer"]`, chặn tuyệt đối khả năng rò rỉ một ticket chưa được người độc lập phê duyệt ngay cả khi dữ liệu `outbox` gặp bất thường.

---

### Câu 4
**Tiêu chí chọn 3 `APPROVED` và 2 `REJECTED` trong `G08` là gì, và vì sao không duyệt hàng loạt toàn bộ 113 cảnh báo?**

- Trong hàng đợi ban đầu gồm `113` cảnh báo `ALERT` (trên tổng số `600` quyết định Test), mục tiêu kiểm thử của bài thực hành yêu cầu rà soát độc lập đúng `5` cảnh báo tiêu biểu (`3 APPROVED` + `2 REJECTED`) sau khi đối chiếu với dữ liệu gốc (`test_source.csv` và `part-001/002.csv`), tuyệt đối không dùng script duyệt hàng loạt toàn bộ hàng đợi.
- Tôi chọn **3 ca `APPROVED`** có điểm bất thường cao nhất toàn tập Test, đại diện cho cả hai phía nóng/lạnh và 3 cảm biến ở 3 zone khác nhau (`L4T000461` trên `S01`/`zone-1` giảm sâu `5.81 °C` với `score = 5.493727`; `L4T000231` trên `S11`/`zone-3` tăng vọt `38.72 °C` với `score = 5.267773`; `L4T000217` trên `S17`/`zone-4` tăng vọt `38.55 °C` với `score = 5.008094`) để ưu tiên kiểm tra cảm biến sai lệch nghiêm trọng.
- Tôi chọn **2 ca `REJECTED`** là 2 cảnh báo có điểm thấp nhất trong toàn bộ 113 alert (`L4T000340` trên `S20`/`zone-4` với `score = 1.504114` chỉ cao hơn ngưỡng `1.50` đúng `0.004114`, và `L4T000548` trên `S08`/`zone-2` với `score = 1.514232` chỉ cao hơn ngưỡng `0.014232`) để đưa vào diện theo dõi thủ công trong giới hạn 3 ticket của bài lab. Việc chọn có căn cứ định lượng từ dữ liệu nguồn phản ánh đúng bản chất Human-in-the-Loop trước khi kích hoạt hành động.

---

**Đàm Quang Tiến — MSSV: 24022463 — Role D**

**Trạng thái hoàn thiện:** phần cài đặt `make_action_key` (khớp SHA-256 khóa chính sách nhóm), đối chiếu 5 dòng nguồn CSV gốc, bộ kiểm chứng `G05–G11` trên Action Server dùng chung (`600` decisions, `3` tickets phân biệt sau phục hồi HTTP 503, `670` bản ghi audit nối anchor) và phần trả lời vấn đáp đã hoàn tất; kịch bản demo 2 phút đã sẵn sàng trình bày. *(Ghi chú: có sử dụng AI hỗ trợ rà soát đối chiếu số liệu và biên tập tài liệu báo cáo).*
