# Lab 4 phần B — Lê Ngọc Minh Cường (TV2, 24022277)

> Báo cáo cá nhân đầy đủ theo mẫu nhóm xem tại [`individual/24022277_LeNgocMinhCuong_RoleB.md`](../24022277_LeNgocMinhCuong_RoleB.md).

## Kết quả T1 (Baseline & kiểm tra cutoff hai chiều)

- [`fit_baseline`](../../templates/decision_impl.py) và bản cài đặt độc lập của TV2 [`fit_baseline_tv2.py`](fit_baseline_tv2.py) tính `median_c`, `mad_c`, `scale_c` cho từng `sensor_id` bằng số học `Decimal` chính xác, chỉ làm tròn `ROUND_HALF_UP` ở bước xuất chuỗi (2 chữ số thập phân cho `median_c`, `mad_c`; 6 chữ số thập phân cho `scale_c`).
- Với số quan sát chẵn, median là đúng trung điểm `(x[mid-1] + x[mid]) / 2`. `scale_c = max(1.4826 × MAD, 0.50)` dùng **MAD chính xác chưa làm tròn**. Hàm không lọc `n < 30` (việc đó thuộc `score_event`).
- Hàm **raise `ValueError`** ngay (không âm thầm bỏ dòng) nếu:
  1. Trùng `record_id` hoặc thiếu `record_id` / `sensor_id`;
  2. `event_time_utc >= 2026-02-09T00:00:00Z` **hoặc** `ingest_time_utc >= 2026-02-09T00:00:00Z` (hoặc timestamp không có timezone offset);
  3. `temperature_c` không parse được, `NaN`/`Inf`, hoặc nằm ngoài `[-30.00, 60.00]` °C.
- Giữ lại các dòng trễ lịch sử hợp lệ có cả hai mốc trước cutoff (`220` dòng `is_late = true` trong Silver).
- [`work/baseline.json`](../../work/baseline.json) chứa đủ **20/20 cảm biến (`S01–S20`)** từ `9.710` dòng Silver (`S01–S10` có `n = 486`, `S11–S20` có `n = 485`; `median_c` từ `22.00` đến `23.90`; tất cả `mad_c = "2.00"`, `scale_c = "2.965200"`). Kết quả khớp byte-cho-byte giữa `templates/decision_impl.py` (đã khóa hash cùng `work/lock_receipt.json`), `individual/tv2/fit_baseline_tv2.py`, và [baseline tham chiếu của TV3](../tv3/baseline.json).

## Kiểm tra chéo độc lập (B1–B6)

Script [`check_role_b.py`](check_role_b.py) xuất bằng chứng ra [`role_b_check.json`](role_b_check.json):

| Mã | Nội dung kiểm tra | Kết quả |
| --- | --- | --- |
| **B1** | 15/15 file đầu vào khớp kích thước byte và SHA-256 trong `manifests/inputs_convenience.json` | PASS |
| **B2** | 9.710 dòng Silver: 0 trùng ID, 0 dòng ≥ cutoff trên cả hai mốc (`max_event = 2026-02-06T01:40:00Z`, `max_ingest = 2026-02-06T01:41:00Z`), 0 dòng ngoài `[-30, 60]`, giữ 220 dòng trễ lịch sử | PASS |
| **B3** | `fit_baseline` (cả bản nhóm đã khóa và bản TV2) khớp tuyệt đối với cài đặt độc lập bằng `fractions.Fraction` (không dùng `Decimal`) trên cả 20 cảm biến (`baseline_sha256 = 6e0d43a4…351e`) | PASS |
| **B4** | Khớp 100% với `work/baseline.json` và `individual/tv3/baseline.json` | PASS |
| **B5** | 9 đột biến dữ liệu (late arrival có `ingest_time_utc` sau cutoff, `event` tại cutoff, `ingest` tại cutoff, trùng `record_id`, `NaN`, `Infinity`, `60.01`, `-30.01`, thiếu timezone offset) đều `raise ValueError`; dòng trễ lịch sử trước cutoff được giữ (`n` tăng 1) | PASS |
| **B6** | Trung bình có trọng số theo site trên `gold_lab3.json` (`Σ sum_temperature_c / Σ n_observations`) khớp tuyệt đối khi tổng hợp lại trực tiếp từ 9.710 dòng Silver theo từng site và từng ngày | PASS |

### Kiểm chứng trung bình có trọng số trên Gold (`gold_lab3.json`)

| Site | Số ngày | Tổng `n_observations` | Tổng `sum_temperature_c` | Weighted mean (đúng) | Dashboard (4dp) | Unweighted mean of daily means (sai) | Độ lệch (sai − đúng) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `zone-1` | 5 | 2.430 | 54219.00 | **22.312346** | `22.3123` | 22.126069 | −0.186276 °C |
| `zone-2` | 5 | 2.430 | 55437.00 | **22.813580** | `22.8136` | 22.588629 | −0.224951 °C |
| `zone-3` | 5 | 2.425 | 56534.50 | **23.313196** | `23.3132` | 22.934869 | −0.378327 °C |
| `zone-4` | 5 | 2.425 | 56740.00 | **23.397938** | `23.3979` | 23.059857 | −0.338081 °C |

Số quan sát mỗi ngày không đều: các ngày `02-02..02-04` có `619–720` quan sát/site, ngày `02-05` có `340–341` quan sát/site, riêng ngày `02-06` chỉ có **25 quan sát/site** (nhiệt độ trung bình thấp hơn, khoảng `21.30–21.60` °C). Nếu lấy trung bình cộng không trọng số của 5 trung bình ngày thì ngày `02-06` (25 mẫu) bị gán trọng số ngang ngày 720 mẫu, làm kết quả lệch thấp đi từ `0.19` đến `0.38` °C.

## Câu hỏi bảo vệ của Role B

**Vì sao cutoff lịch sử phải kiểm tra cả `ingest_time_utc` bên cạnh `event_time_utc`?**

- Baseline tại mốc đóng băng `2026-02-09T00:00:00Z` chỉ được phép sử dụng thông tin **đã xảy ra và đã được hệ thống ghi nhận** trước mốc đó.
- Một bản ghi đo lúc `2026-02-08T23:00:00Z` (`event_time_utc < cutoff`) nhưng do đứt kết nối mạng đến `2026-02-10T08:00:00Z` mới tới hệ thống (`ingest_time_utc >= cutoff`) thì tại thời điểm `2026-02-09T00:00:00Z` chưa hề tồn tại trong Lakehouse.
- Nếu chỉ lọc theo `event_time_utc < cutoff`, bản ghi đến trễ này sẽ lọt vào tập fit baseline — gây **rò rỉ dữ liệu tương lai do hàng đến trễ (late-arrival data leakage)**, làm baseline ở bước đánh giá khác với baseline thực tế có thể tính được tại thời điểm chốt chính sách, đồng thời phá vỡ tính tái lập (chạy lại pipeline sau khi có thêm dữ liệu trễ sẽ làm đổi `baseline_sha256` và `policy_id`).
- Ngược lại, các bản ghi đến trễ trong quá khứ nhưng có cả `event_time_utc < cutoff` lẫn `ingest_time_utc < cutoff` (ví dụ `2026-02-02T03:10:30Z` được ingest lúc `2026-02-02T03:40:30Z`, `is_late = True`) đã hiện diện đầy đủ trước cutoff nên là dữ liệu lịch sử hợp lệ và phải được giữ lại.

## Kịch bản Demo cá nhân 2 phút

1. **0:00–0:40 — Logic `fit_baseline` & số học `Decimal`.** Mở `fit_baseline` trong `templates/decision_impl.py` và `individual/tv2/fit_baseline_tv2.py`: chỉ ra 3 cổng kiểm tra (`record_id` duy nhất, cutoff hai chiều `event_time_utc` & `ingest_time_utc`, miền nhiệt độ `[-30, 60]`), cách tính median chẵn bằng trung điểm chính xác và `scale_c = max(1.4826 * MAD, 0.50)` dùng MAD chưa làm tròn (minh họa bằng `test_scale_uses_unrounded_mad` trong `tests/test_role_b.py`: MAD = `1.505` hiển thị `"1.51"` nhưng `scale_c = "2.231313"` chứ không phải `"2.238726"`).
2. **0:40–1:20 — Chặn rò rỉ bitemporal & giữ dòng trễ lịch sử.** Chạy `python individual/tv2/check_role_b.py`, mở `B5_leakage_mutations` trong `individual/tv2/role_b_check.json`: chỉ ra bản ghi có `event = 2026-02-08T23:00Z` nhưng `ingest = 2026-02-10T08:00Z` bị chặn bởi `ValueError`, trong khi bản ghi trễ ngày `2026-02-02` (cả hai mốc trước cutoff) được giữ lại.
3. **1:20–2:00 — Đối chiếu độc lập bằng `Fraction` & Weighted Mean trên Gold.** Mở `B3_independent_recompute` và `B6_gold_weighted_site_means`: 20/20 cảm biến khớp tuyệt đối với cài đặt `Fraction` và `work/baseline.json`; giải thích bảng so sánh `Σ sum_temperature_c / Σ n_observations` với trung bình không trọng số của các ngày khi ngày `2026-02-06` chỉ có 25 quan sát/site.

## Lệnh kiểm tra & tái lập (chạy từ `Lab4-Student-Starter`)

```powershell
python -m unittest discover -s tests -p test_role_b.py -v
python -m unittest discover -s tests -v
python individual/tv2/check_role_b.py
```
