# BÁO CÁO CÁ NHÂN — INDIVIDUAL ASSESSMENT

**Học phần:** Cloud-Native Big Data Infrastructure & Governance  
**Bài thực hành:** Lab 4 — Decision Support & Data-Driven Action

| Thông tin | Nội dung |
| --- | --- |
| Họ và tên | Lê Ngọc Minh Cường |
| MSSV | `24022277` |
| Vai trò | TV2 / Role B — Historical Baseline, Bitemporal Cutoff & Gold Weighted Aggregation Verification (`T1`) |
| Sandbox Token | Không yêu cầu token (`No token needed` — xử lý ngoại tuyến trên dữ liệu thượng nguồn Lab 3 trước bước đóng băng chính sách) |
| Nhiệm vụ chính | Cài đặt & kiểm chứng `fit_baseline(rows, contract)` (`T1`); thực thi `preflight` & `baseline`; kiểm chứng trung bình có trọng số theo site trên `gold_lab3.json` |
| Nhiệm vụ chéo | Đối chiếu độc lập 20/20 cảm biến bằng số học hữu tỷ (`fractions.Fraction`); kiểm thử 9 đột biến rò rỉ/dữ liệu lỗi (`B5`); đối chiếu `work/baseline.json` với `individual/tv3/baseline.json` của TV3, ràng buộc khóa `candidate_policy.json`/`lock_receipt.json` và bảng Gold lịch sử trên `work/dashboard.html` của TV5 |
| Nhóm thực hiện | `bd-g10` / `team-01` |
| Commits chính | `555777e` (`Task B baseline va kiem tra cutoff`), `c0d9ef0` (`Hoan thien task B`) |
| Môi trường chạy | Windows PowerShell, Python 3.14.10 (thuần thư viện chuẩn: `datetime`, `decimal`, `fractions`, `json`, `unittest`) |
| Trusted Manifest SHA-256 | `1a4a8475166bea72626ea3b4fc4fdf84b1681dac18f7fa58844b7e60b7fc806e` (`15 / 15` tệp hợp lệ) |
| Silver / Gold SHA-256 | `d0e76f8b3525282d09c71a2e813ec91abcad2440f6f3eeaf8b7cbc55d922162a` / `095c9b84ddcb2426f2a5cbbd7d46b0a35c579c7c609daba6021a7295cf5be8b4` |
| Baseline Canonical SHA-256 | `6e0d43a4e3c5f714ee3eb205d1456b029d64db349837653b54cc5cbe1798351e` ([`work/baseline.json`](../work/baseline.json)) |
| TV2 Authored Code SHA-256 | `cdadec593b068190b3ab86af55aa4622e6c9bb194109b2b9e0d224fd02f50568` ([`individual/tv2/fit_baseline_tv2.py`](tv2/fit_baseline_tv2.py)) |
| Locked Group Code SHA-256 | `aef5159cd84701151d1b07a68451298ea5482dc618442e7e0c581b85c85c03cc` ([`templates/decision_impl.py`](../templates/decision_impl.py)) |
| Locked Policy ID | `d6f6c09805b027415068f1a747f36ad51b6fdc57d0ebfaf11e40d34fdaa73b85` (`threshold = 1.50`) |

---

## Phần 1: Đóng góp kỹ thuật (10 điểm)

### 1.1 Bối cảnh và thách thức trước khi thực hiện

Bước `T1` là nền tảng thống kê cho toàn bộ hệ thống hỗ trợ quyết định của Lab 4: chuyển bảng `silver_lab3.jsonl` (`9,710` quan sát của 20 cảm biến `S01–S20`) và bảng `gold_lab3.json` (`20` nhóm `4 site × 5 ngày`) kế thừa từ Lab 3 thành tham số vị trí/độ phân tán lịch sử phục vụ chấm điểm bất thường ở `T2–T5`. Quá trình thiết kế `fit_baseline` và kiểm chứng ngữ cảnh Gold đối mặt với ba rủi ro kỹ thuật cốt lõi:

1. **Rò rỉ dữ liệu hai chiều (*Bitemporal Data Leakage*):** Nếu chỉ lọc theo `event_time_utc < 2026-02-09T00:00:00Z`, một quan sát đo trước mốc cắt nhưng đến sau mốc cắt (ví dụ do mất mạng, `ingest_time_utc >= 2026-02-09T00:00:00Z`) vẫn lọt vào tập fit baseline — làm rò rỉ thông tin chưa hề tồn tại tại thời điểm đóng băng chính sách. Ngược lại, nếu lọc sai bằng cờ `is_late == False`, hệ thống sẽ xóa mất `220` quan sát trễ lịch sử hợp lệ có cả hai mốc thời gian đều nằm trước cutoff.
2. **Sai số số học và sai hợp đồng từ chối đầu vào:** Trung bình/độ lệch chuẩn dễ bị kéo lệch bởi giá trị ngoại lai, còn số dấu phẩy động nhị phân (`float`) gây sai lệch khi làm tròn ở ranh giới ngưỡng. Hợp đồng [`schemas/decision_contract.json`](../schemas/decision_contract.json) bắt buộc dùng số học `Decimal` chính xác với quy tắc làm tròn `ROUND_HALF_UP`, tính trung vị chẵn bằng trung điểm chính xác, dùng `MAD` chưa làm tròn để tính `scale_c = max(1.4826 * MAD, 0.50)`, giữ mọi cảm biến hiện diện (không lọc `n < 30` ở `T1`), và **raise `ValueError`** ngay khi gặp trùng `record_id`, mốc thời gian chạm/vượt cutoff, thiếu timezone offset, hoặc nhiệt độ `NaN`/`Inf`/ngoài miền `[-30.00, 60.00]` °C.
3. **Sai lệch mẫu số khi tổng hợp bối cảnh Gold:** Bảng `gold_lab3.json` đóng vai trò ngữ cảnh lịch sử trên Dashboard (tuyệt đối không phải nhãn huấn luyện). Vì số quan sát mỗi ngày trong cùng một site chênh lệch rất lớn (`619–720` mẫu ở các ngày đủ so với chỉ `25` mẫu ở ngày `2026-02-06`), lấy trung bình cộng của các trung bình ngày sẽ gây sai số đáng kể so với trung bình có trọng số quan sát `Σ sum_temperature_c / Σ n_observations`.

Vai trò của tôi (Lê Ngọc Minh Cường — TV2 / Role B) là cài đặt và kiểm chứng toàn diện `fit_baseline`, vận hành kiểm tra đầu vào/tạo baseline (`preflight`, `baseline`), xây dựng bộ kiểm thử biên và kiểm tra chéo độc lập `B1–B7`, đồng thời kiểm định trung bình có trọng số trên bảng Gold kế thừa từ Lab 3 và đối chiếu với Dashboard cuối cùng của nhóm.

---

### 1.2 Công việc kỹ thuật đã thực hiện

#### 1. Cài đặt `fit_baseline` tuân thủ hợp đồng bitemporal và số học `Decimal`

- Xây dựng hàm `fit_baseline(rows, contract)` cùng hai hàm hỗ trợ `_parse_utc` và `_exact_median` trong [`individual/tv2/fit_baseline_tv2.py`](tv2/fit_baseline_tv2.py) (chỉ dùng thư viện chuẩn Python):

```python
event_time = _parse_utc(row.get("event_time_utc"), f"{record_id}.event_time_utc")
ingest_time = _parse_utc(row.get("ingest_time_utc"), f"{record_id}.ingest_time_utc")
if event_time >= cutoff:
    raise ValueError(f"{record_id}: event_time_utc is not before the fit cutoff")
if ingest_time >= cutoff:
    raise ValueError(f"{record_id}: ingest_time_utc is not before the fit cutoff (leakage)")
...
median = _exact_median(values)
mad = _exact_median([abs(v - median) for v in values])
scale = max(mad_scale * mad, floor)  # dùng MAD chính xác chưa làm tròn
baseline[sensor_id] = {
    "n": len(values),
    "median_c": format(median.quantize(two_dp, rounding=ROUND_HALF_UP), "f"),
    "mad_c": format(mad.quantize(two_dp, rounding=ROUND_HALF_UP), "f"),
    "scale_c": format(scale.quantize(six_dp, rounding=ROUND_HALF_UP), "f"),
}
```

- Do Thành viên D đã hoàn tất tích hợp, hiệu chỉnh và khóa mã nguồn [`templates/decision_impl.py`](../templates/decision_impl.py) (`decision_code_sha256 = aef5159cd847...`) trong [`work/candidate_policy.json`](../work/candidate_policy.json) và [`work/lock_receipt.json`](../work/lock_receipt.json) trước bước đồng bộ cuối, nhóm giữ nguyên tệp đã khóa để bảo toàn tính toàn vẹn của phiên sandbox chung, đồng thời lưu mã tác giả của TV2 tại [`individual/tv2/fit_baseline_tv2.py`](tv2/fit_baseline_tv2.py) và chạy song song toàn bộ bộ kiểm thử biên lẫn đối chiếu dữ liệu thật trên **cả hai bản cài đặt** để chứng minh kết quả hoàn toàn đồng nhất (0 sai khác trên toàn bộ 20 cảm biến và 9 đột biến).

#### 2. Chạy `preflight` & `baseline` và xác minh đầu ra 20 cảm biến (`T1`)

- Chạy `python tools/run_lab.py preflight` và `python tools/run_lab.py baseline` với `--trusted-manifest manifests/inputs_convenience.json`: xác minh đủ `15 / 15` tệp đầu vào ([`work/input_check.json`](../work/input_check.json)), chế độ bàn giao `course-fallback` (`9,710` dòng Silver, `20` nhóm Gold, `max_event = 2026-02-06T01:40:00Z`, `max_ingest = 2026-02-06T01:41:00Z`, đều nhỏ hơn `2026-02-09T00:00:00Z`), giữ toàn bộ `220` dòng trễ lịch sử hợp lệ (`is_late = true`) và xuất [`work/baseline.json`](../work/baseline.json).

##### Bảng 1 — Tóm tắt kết quả `work/baseline.json` (20/20 cảm biến từ 9.710 dòng Silver)

| Nhóm cảm biến | Số lượng cảm biến | Số quan sát `n` / cảm biến | Khoảng `median_c` (°C) | `mad_c` (°C) | `scale_c` (`max(1.4826×MAD, 0.50)`) | Chạm sàn `0.50` |
| --- | ---: | ---: | --- | ---: | ---: | :---: |
| `S01` – `S10` | 10 | `486` | `22.10` – `23.00` (bước `+0.10`) | `2.00` | `2.965200` | Không |
| `S11` – `S19` | 9 | `485` | `23.10` – `23.90` (bước `+0.10`) | `2.00` | `2.965200` | Không |
| `S20` | 1 | `485` | `22.00` | `2.00` | `2.965200` | Không |
| **Tổng cộng** | **20 / 20** | **9.710** | **`22.00` – `23.90`** | **`2.00`** | **`2.965200`** | **0 / 20** |

#### 3. Kiểm chứng trung bình có trọng số trên `gold_lab3.json` và đối chiếu Dashboard

- Kiểm định công thức `site_mean = Σ sum_temperature_c / Σ n_observations` trên 20 nhóm `(site, event_date)` của [`data/upstream/gold_lab3.json`](../data/upstream/gold_lab3.json), tổng hợp lại trực tiếp từ 9.710 dòng `silver_lab3.jsonl` để đối chiếu từng ngày/từng site, và đối chiếu trực tiếp với bảng *1. Historical lakehouse context* trong [`work/dashboard.html`](../work/dashboard.html):

##### Bảng 2 — Trung bình có trọng số theo site (đúng) so với trung bình cộng các trung bình ngày (sai)

| Site | Số ngày | `Σ n_observations` | `Σ sum_temperature_c` | `n_late` | Weighted mean (đúng, 6dp) | Dashboard (`work/dashboard.html`) | Unweighted mean of daily means (sai) | Độ lệch (sai − đúng) | Khớp Silver & Dashboard |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| `zone-1` | 5 | `2,430` | `54219.00` | `55` | **`22.312346`** | `22.3123` | `22.126069` | `−0.186276 °C` | Đạt |
| `zone-2` | 5 | `2,430` | `55437.00` | `55` | **`22.813580`** | `22.8136` | `22.588629` | `−0.224951 °C` | Đạt |
| `zone-3` | 5 | `2,425` | `56534.50` | `55` | **`23.313196`** | `23.3132` | `22.934869` | `−0.378327 °C` | Đạt |
| `zone-4` | 5 | `2,425` | `56740.00` | `55` | **`23.397938`** | `23.3979` | `23.059857` | `−0.338081 °C` | Đạt |
| **Tổng** | **20** | **9,710** | **222930.50** | **220** | — | — | — | **−0.19 đến −0.38 °C** | **4 / 4** |

- **Nguyên nhân gây lệch ở công thức sai:** Các ngày `2026-02-02` đến `2026-02-04` có `619–720` quan sát/site, ngày `2026-02-05` có `340–341` quan sát/site, riêng ngày `2026-02-06` chỉ có **25 quan sát/site** (nhiệt độ trung bình thấp hơn, khoảng `21.30–21.60` °C). Nếu tính trung bình không trọng số của 5 trung bình ngày, 25 dòng của ngày cuối bị gán trọng số `20%` ngang bằng với ngày 720 dòng, kéo giá trị trung bình tụt xuống `0.19–0.38` °C.

**Các artifact chính liên quan đến Role B:**

- [`individual/tv2/fit_baseline_tv2.py`](tv2/fit_baseline_tv2.py) — Bản cài đặt `fit_baseline` độc lập của TV2 (SHA-256 `cdadec59…0568`), tương đương tuyệt đối với [`templates/decision_impl.py`](../templates/decision_impl.py).
- [`tests/test_role_b.py`](../tests/test_role_b.py) — 24 unit tests (`12` ca kiểm thử biên chạy đồng thời trên cả `FrozenGroupImplTests` và `Tv2IndependentImplTests`).
- [`individual/tv2/check_role_b.py`](tv2/check_role_b.py) & [`individual/tv2/role_b_check.json`](tv2/role_b_check.json) — Script và biên bản đối chiếu độc lập `B1–B7` (`all_pass: true`).
- [`work/input_check.json`](../work/input_check.json), [`work/handoff.json`](../work/handoff.json), [`work/gold_context.json`](../work/gold_context.json), [`work/baseline.json`](../work/baseline.json) — Các sản phẩm KPI `T1`.
- [`individual/tv2/README.md`](tv2/README.md), [`templates/contributions.csv`](../templates/contributions.csv), [`templates/report.md`](../templates/report.md) — Tài liệu bàn giao và tổng hợp báo cáo nhóm.

---

### 1.3 Kết quả và giới hạn

- Toàn bộ tiêu chí KPI `T1` đều đạt: `15/15` hash đầu vào hợp lệ, `0` trùng `record_id`, `0` vi phạm cutoff hai chiều, `20/20` cảm biến đúng chuẩn `Decimal`, `baseline_sha256` khớp với [`work/candidate_policy.json`](../work/candidate_policy.json) và [`work/lock_receipt.json`](../work/lock_receipt.json).
- *Giới hạn thực tế:* Tập đầu vào lịch sử sử dụng gói bàn giao `course-fallback` (`Lab3-TA-Reference.zip`) thay vì đọc trực tiếp từ cụm Delta đang chạy. Ngoài ra, trên 9.710 dòng Silver thực tế mọi cảm biến đều có `n >= 485` và `mad_c = 2.00` (chưa chạm ngưỡng `n < 30` hay sàn `scale_floor_c = 0.50`), nên các nhánh biên này được kiểm chứng bằng dữ liệu tổng hợp có kiểm soát trong [`tests/test_role_b.py`](../tests/test_role_b.py).

---

## Phần 2: Kiểm tra thực hành độc lập & Kịch bản Demo 2 phút (10 điểm)

### 2.1 Kiểm tra chéo độc lập (`B1–B7`) và bộ kiểm thử 43 unit test

Tôi xây dựng [`individual/tv2/check_role_b.py`](tv2/check_role_b.py) với một cài đặt độc lập hoàn toàn bằng phân số chính xác `fractions.Fraction` (không dùng `Decimal` hay `statistics.median`) để tránh lỗi xác nhận vòng tròn, đồng thời đối chiếu chéo với sản phẩm của TV3 (Validation baseline), TV4 (policy/lock) và TV5 (Dashboard):

| Mã | Kiểm tra độc lập | Kết quả đo được trong [`role_b_check.json`](tv2/role_b_check.json) | Trạng thái |
| :---: | --- | --- | :---: |
| **B1** | Xác minh manifest đầu vào | `15 / 15` tệp khớp kích thước byte và SHA-256 | Đạt |
| **B2** | Kiểm tra quần thể Silver | `9,710` dòng, `0` trùng ID, `0` dòng `>= cutoff` ở cả hai mốc, `0` dòng ngoài `[-30, 60]`, giữ `220` dòng trễ lịch sử | Đạt |
| **B3** | Tính lại độc lập bằng `fractions.Fraction` | `20 / 20` cảm biến (`S01–S20`) khớp 100% giữa bản khóa nhóm, bản TV2 và bản `Fraction` (`baseline_sha256 = 6e0d43a4…351e`) | Đạt |
| **B4** | Đối chiếu `work/baseline.json` & TV3 | Khớp tuyệt đối với [`work/baseline.json`](../work/baseline.json) và [`individual/tv3/baseline.json`](tv3/baseline.json) | Đạt |
| **B5** | Kiểm thử 9 đột biến rò rỉ / đầu vào lỗi | Cả `templates/decision_impl.py` và `fit_baseline_tv2.py` đều `raise ValueError` ở `9 / 9` đột biến (`MUT1–MUT8` + trùng ID) và giữ `MUT_OK` (`n: 486 -> 487`) | Đạt |
| **B6** | Đối chiếu Gold weighted mean từ Silver | `20 / 20` dòng `(site, event_date)` khớp Silver (`0` sai khác); 4/4 weighted site mean khớp hoàn toàn | Đạt |
| **B7** | Ràng buộc khóa policy & Dashboard mục 1 | `baseline_sha256`, `handoff_sha256`, `decision_code_sha256` khớp giữa `candidate_policy.json` và `lock_receipt.json`; `work/dashboard.html` hiển thị chính xác 4/4 weighted site mean (4dp) | Đạt |
| **Unit** | Toàn bộ bộ kiểm thử `tests/` | **43 / 43 tests PASS** (`test_public` 8/8, `test_role_b` 24/24, `test_role_c` 7/7, `test_audit` 4/4) | Đạt |

##### Chi tiết 10 kịch bản kiểm thử rò rỉ & đầu vào (`B5`)

| Kịch bản | Dữ liệu tiêm thử | Kỳ vọng | Kết quả (`group` / `tv2`) |
| --- | --- | --- | :---: |
| `late_arrival_ingest_after_cutoff` | `event = 2026-02-08T23:00:00Z`, `ingest = 2026-02-10T08:00:00Z` | `ValueError` | `ValueError` / `ValueError` |
| `event_at_cutoff` | `event = 2026-02-09T00:00:00Z`, `ingest = 2026-02-09T00:00:00Z` | `ValueError` | `ValueError` / `ValueError` |
| `ingest_exactly_at_cutoff` | `event = 2026-02-08T23:59:59Z`, `ingest = 2026-02-09T00:00:00Z` | `ValueError` | `ValueError` / `ValueError` |
| `duplicate_record_id` | Lặp lại `record_id = R000381` | `ValueError` | `ValueError` / `ValueError` |
| `nan_temperature` / `inf_temperature` | `temperature_c = "NaN"` / `"Infinity"` | `ValueError` | `ValueError` / `ValueError` |
| `above_60` / `below_minus_30` | `temperature_c = "60.01"` / `"-30.01"` | `ValueError` | `ValueError` / `ValueError` |
| `naive_timestamp_without_offset` | `2026-02-02T03:10:30` (thiếu `Z` / offset) | `ValueError` | `ValueError` / `ValueError` |
| `historical_late_before_cutoff_retained` | `event = 2026-02-02T03:10:30Z`, `ingest = 03:40:30Z`, `is_late = True` | Giữ lại (`n + 1`) | `487` / `487` |

Lệnh tái lập toàn bộ kiểm tra từ thư mục `Lab4-Student-Starter`:

```powershell
python -B -m unittest discover -s tests -p test_role_b.py -v
python -B -m unittest discover -s tests -v
python -B individual/tv2/check_role_b.py
```

---

### 2.2 Kịch bản Demo cá nhân 2 phút (Role B)

| Mốc thời gian | Thao tác màn hình | Nội dung trình bày ngắn gọn |
| --- | --- | --- |
| **0:00–0:35** | Mở `fit_baseline` trong [`templates/decision_impl.py`](../templates/decision_impl.py) và [`tests/test_role_b.py`](../tests/test_role_b.py) | Giới thiệu MSSV `24022277`, Role B (`T1`). Chỉ rõ 3 cổng từ chối (`record_id` duy nhất, bitemporal cutoff trên cả `event_time_utc` và `ingest_time_utc`, nhiệt độ hữu hạn trong `[-30, 60]`), cách tính trung vị chẵn và `test_scale_uses_unrounded_mad` (`MAD = 1.505` hiển thị `"1.51"` nhưng `scale_c = "2.231313"`, không làm tròn trung gian). |
| **0:35–1:15** | Chạy `python -B -m unittest discover -s tests -p test_role_b.py -v` và `python -B individual/tv2/check_role_b.py` | Chỉ ra `24/24` test Role B và `7/7` kiểm tra `B1–B7` đều PASS. Mở mục `B5` trong [`role_b_check.json`](tv2/role_b_check.json): chứng minh dòng đo lúc `2026-02-08T23:00Z` nhưng ingest ngày `2026-02-10` bị chặn bằng `ValueError`, trong khi `220` dòng trễ lịch sử trước cutoff vẫn được giữ. |
| **1:15–1:45** | Mở mục `B3`, `B6`, `B7` trong [`role_b_check.json`](tv2/role_b_check.json) và [`work/dashboard.html`](../work/dashboard.html) | Cho thấy 20/20 cảm biến khớp tuyệt đối giữa cài đặt `Decimal`, bản `Fraction` độc lập và `work/baseline.json`; chỉ ra bảng weighted site mean trên Gold (`22.3123`, `22.8136`, `23.3132`, `23.3979` °C) khớp từng chữ số với mục 1 Dashboard và tránh sai số `0.19–0.38` °C của trung bình ngày không trọng số. |
| **1:45–2:00** | Mở [`work/candidate_policy.json`](../work/candidate_policy.json) và [`work/lock_receipt.json`](../work/lock_receipt.json) | Kết luận: `baseline_sha256` (`6e0d43a4…`) và `decision_code_sha256` (`aef5159c…`) đã được khóa nhất quán cho toàn bộ pipeline `T2–T5`. |

---

## Phần 3: Câu hỏi vấn đáp (10 điểm)

### Câu 1 (Câu hỏi bảo vệ cốt lõi Role B)
**Why must the history cutoff check `ingest_time_utc` in addition to `event_time_utc`? (Vì sao mốc cắt lịch sử phải kiểm tra cả `ingest_time_utc` bên cạnh `event_time_utc`?)**

1. **Mô phỏng đúng tri thức tại thời điểm chốt chính sách (`point-in-time correctness`):** Baseline được cố định tại `2026-02-09T00:00:00Z` phải chỉ phản ánh những quan sát **đã xảy ra (`event_time_utc < cutoff`) và đã thực sự được hệ thống tiếp nhận (`ingest_time_utc < cutoff`)** trước thời điểm đó.
2. **Ngăn chặn rò rỉ dữ liệu đến trễ (*late-arrival leakage*):** Một quan sát đo lúc `2026-02-08T23:00:00Z` (`event_time_utc < cutoff`) nhưng do đứt kết nối mạng đến `2026-02-10T08:00:00Z` mới về tới hệ thống (`ingest_time_utc >= cutoff`) thì tại `2026-02-09T00:00:00Z` chưa hề tồn tại trong Lakehouse. Nếu chỉ kiểm tra `event_time_utc`, bản ghi tương lai này lọt vào bước fit, làm baseline lúc đánh giá khác với baseline hệ thống có thể tính được ngoài thực tế và làm mất tính tái lập (chạy lại pipeline sau khi dữ liệu trễ về thêm sẽ làm đổi `baseline_sha256` và `policy_id`).
3. **Không đánh mất dữ liệu trễ lịch sử hợp lệ:** Ngược lại, `220` bản ghi có `is_late = true` trong `silver_lab3.jsonl` (ví dụ `R000381`: `event = 2026-02-02T03:10:30Z`, `ingest = 2026-02-02T03:40:30Z`) tuy đến trễ 30 phút so với thời điểm đo nhưng cả hai mốc đều trước `2026-02-09T00:00:00Z`, nên hoàn toàn đã hiện diện tại thời điểm cutoff và phải được giữ lại.
4. **Từ chối tường minh thay vì bỏ qua âm thầm:** Khi phát hiện bất kỳ dòng nào chạm hoặc vượt cutoff trên một trong hai mốc thời gian, `fit_baseline` lập tức `raise ValueError` để lỗi rò rỉ bị phơi bày ngay ở ranh giới đầu vào, không âm thầm làm thay đổi thống kê baseline.

---

### Câu 2
**Tại sao dùng `Median / MAD` (với hệ số `1.4826` và sàn `0.50`) thay vì `Mean / Standard Deviation`, và tại sao `fit_baseline` không lọc bỏ cảm biến có `n < 30`?**

- **Tính bền vững trước ngoại lai:** Nếu tập lịch sử chứa các đột biến nóng/lạnh ngắn hạn, `Mean` và `Std` bị kéo lệch mạnh, khiến độ lệch chuẩn phình to và làm giảm khả năng phát hiện bất thường sau này (*masking effect*). `Median` và `MAD = median(|x - median|)` có điểm gãy (*breakdown point*) lên tới 50% nên giữ ổn định ngay cả khi có ngoại lai. Hệ số `1.4826` quy đổi `MAD` về cùng thang đo độ lệch chuẩn của phân phối chuẩn; sàn `0.50` °C ngăn mẫu số `scale_c` tiến về `0` (gây chia cho `0` hoặc điểm bất thường bùng nổ khi cảm biến ghi giá trị gần như hằng số).
- **Tách biệt trách nhiệm giữa `T1` và `T2`:** `fit_baseline` chỉ làm nhiệm vụ ước lượng tham số cho mọi cảm biến có mặt trong lịch sử và lưu kèm cỡ mẫu `n`. Việc chuyển cảm biến thiếu mẫu (`n < 30`) sang tuyến `HOLD / INSUFFICIENT_BASELINE` là quyết định định tuyến thuộc `score_event` (`T2`). Nhờ giữ đủ mọi cảm biến trong `baseline.json`, hệ thống vẫn bảo toàn dấu vết kiểm toán (phân biệt cảm biến hoàn toàn chưa từng xuất hiện với cảm biến mới có dưới 30 mẫu).

---

### Câu 3
**Vì sao trung bình theo site trên `gold_lab3.json` phải tính bằng `Σ sum_temperature_c / Σ n_observations` thay vì trung bình cộng các trung bình ngày, và vai trò của Gold trong Lab 4 là gì?**

- **Trung bình nhóm không có tính cộng tính:** Mỗi dòng trong `gold_lab3.json` đại diện cho một ngày của một site với kích thước mẫu `n_observations` rất khác nhau (`619–720` mẫu ở các ngày đầu so với `25` mẫu ở `2026-02-06`). Chỉ có tổng tử số `sum_temperature_c` và tổng mẫu số `n_observations` mới cộng tính chính xác qua nhiều ngày; lấy trung bình của các `mean_temperature_c` sẽ gán trọng số sai cho ngày thiếu mẫu và làm kết quả ở cả 4 site lệch thấp đi `0.19–0.38` °C.
- **Vai trò đúng của Gold trong Lab 4:** Bảng `gold_lab3.json` chỉ cung cấp **bối cảnh lịch sử** cho mục 1 của Dashboard (cùng độ tin cậy đã xác minh ở Lab 3). Nó tuyệt đối **không** phải nhãn bất thường để huấn luyện hay chọn ngưỡng (việc chọn ngưỡng ở `T2` sử dụng nhãn độc lập `validation_labels.csv` ngày `2026-02-10`).

---

**Khai báo hỗ trợ AI & Trạng thái hoàn thiện:** Tôi sử dụng trợ lý lập trình AI hỗ trợ cấu trúc bộ test biên (`tests/test_role_b.py`), script kiểm tra chéo (`individual/tv2/check_role_b.py`) và biên soạn báo cáo. Mọi số liệu, mã băm và kết quả kiểm thử đều được tự kiểm chứng độc lập thông qua cài đặt `fractions.Fraction`, `43/43` unit test và `7/7` tiêu chí `B1–B7` trên dữ liệu thật. Toàn bộ mã nguồn, bằng chứng, kiểm tra chéo và báo cáo cá nhân Role B đã hoàn tất; kịch bản demo 2 phút đã sẵn sàng.
