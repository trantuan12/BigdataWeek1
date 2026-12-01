# BÁO CÁO CÁ NHÂN — INDIVIDUAL ASSESSMENT

**Học phần:** Cloud-Native Big Data Infrastructure & Governance

**Bài thực hành:** Lab 4 — Decision Support & Data-Driven Action

| Thông tin | Nội dung |
| --- | --- |
| Họ và tên | Lê Toàn |
| MSSV | 24022466 |
| Vai trò | TV3 / Role C — Scoring, Evaluation & Threshold Selection (T2) |
| Nhóm | `bd-g10` / `team-01` |
| Commit đóng góp | `bc19e53` |
| Môi trường | Windows PowerShell, Python 3.14.7, chạy T2 ngoại tuyến |
| Mã và bằng chứng | [Hàm quyết định](../templates/decision_impl.py), [kiểm thử TV3](../tests/test_role_c.py), [Validation của nhóm](../work/validation_report.json) |

## Phần 1 — Đóng góp kỹ thuật (10 điểm)

### Bối cảnh và công việc thực hiện

T2 dùng baseline Median/MAD của T1 và 600 quan sát Validation ngày 2026-02-10 để chọn ngưỡng theo chi phí. Baseline lịch sử có 9.710 quan sát Silver thuộc 20 cảm biến. Nhãn Validation được dùng khi đánh giá và chọn ngưỡng. Tập Test dành cho luồng hành động sau khi khóa policy.

- **`score_event`.** Kiểm tra đủ 30 quan sát baseline và nhiệt độ hữu hạn trong miền `[-30, 60]`. Tính \(|T - median| / scale\) bằng `Decimal` và làm tròn sáu chữ số với `ROUND_HALF_UP`. Quan sát đến trễ hơn 900 giây vào `HOLD` và giữ điểm. Quan sát đủ điều kiện có điểm đã làm tròn lớn hơn hoặc bằng ngưỡng vào `ALERT`. Các điểm đủ điều kiện còn lại vào `NORMAL`.
- **`evaluate`.** Kiểm tra ID dự đoán duy nhất, khớp 1–1 với nhãn nhị phân. Tính ma trận nhầm lẫn trên `ALERT` và `NORMAL`, đồng thời đếm `HOLD` và dương tính bị giữ riêng. Hàm trả đủ 17 chỉ số, với `None` khi mẫu số bằng 0.
- **Hiệu chỉnh.** Chạy 5 ngưỡng và 2 phương án đối chứng trên cùng tập Validation và cùng quy tắc `HOLD`. CLI chọn ứng viên có chi phí thấp nhất. Khi hòa, thứ tự ưu tiên là ít FN, ít FP, rồi ngưỡng cao hơn.

| Cấu hình | TP | FP | TN | FN | HOLD | Chi phí (đơn vị) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **1.50** | **85** | **32** | **462** | **1** | **20** | **804** |
| 2.00 | 82 | 23 | 471 | 4 | 20 | 840 |
| 2.50 | 61 | 16 | 478 | 25 | 20 | 1764 |
| 3.00 | 47 | 10 | 484 | 39 | 20 | 2364 |
| 3.50 | 27 | 4 | 490 | 59 | 20 | 3252 |
| `never_alert` | 0 | 0 | 494 | 86 | 20 | 4500 |
| `temperature_ge_30` | 38 | 12 | 482 | 48 | 20 | 2820 |

Ở ngưỡng `1.50`, precision là `85/117 = 72,65%`, F1 là `170/203 = 83,74%`, coverage là `580/600 = 96,67%`. Công thức chi phí cho kết quả `50 × 1 + 10 × 32 + 2 × 117 + 10 × 20 = 804`. Các chỉ số này đo trên nhãn bất thường tổng hợp của Validation. [Báo cáo đủ 17 chỉ số](../work/validation_report.json)

## Phần 2 — Kiểm tra thực hành độc lập và demo (10 điểm)

### Kiểm chứng

- Lượt TV3 ban đầu tính baseline tham chiếu từ fixture Silver `course-fallback`. Phép tính độc lập bằng số hữu tỉ khớp điểm và tuyến của cả 600 dự đoán ở ngưỡng chọn, cùng 17 chỉ số cho từng cấu hình. [Baseline tham chiếu](tv3/baseline.json) · [Dự đoán](tv3/validation_predictions.json) · [Kết quả ban đầu](tv3/validation_report.json)
- Lượt hiệu chỉnh trên mã nhóm đã tích hợp tái lập báo cáo Validation và ngưỡng `1.50`. SHA-256 của mã quyết định hiện tại khớp với policy và biên nhận khóa. [Policy của nhóm](../work/candidate_policy.json) · [Biên nhận khóa](../work/lock_receipt.json)
- Bộ kiểm thử hiện tại qua **43/43 ca**, gồm **8/8 public** và **7/7 của TV3**. Các ca TV3 bao phủ điểm lạnh sát ngưỡng, biên 900 giây, baseline thiếu, giá trị sai, mẫu số bằng 0 và ID/nhãn lệch. [Kiểm thử TV3](../tests/test_role_c.py)

### Kịch bản demo 2 phút

| Thời gian | Nội dung trình bày |
| --- | --- |
| 0:00–0:40 | Mở `score_event` và ca lạnh có điểm làm tròn `2.500000`. Ở đúng 900 giây, ca này vào `ALERT`. Ở 900,5 giây, ca này vào `HOLD` và giữ điểm. |
| 0:40–1:20 | Mở báo cáo Validation. So sánh ngưỡng `1.50` và `2.00` bằng chi phí 804 và 840, rồi giải thích tác động của ba ca FN chênh lệch. |
| 1:20–2:00 | Dùng 20 ca `HOLD` và bốn dương tính bị giữ để giải thích hai mẫu số recall. |

Dàn ý và lệnh chạy lại có trong hồ sơ kỹ thuật TV3. Demo trực tiếp hoặc video cá nhân đang chờ thực hiện. [Dàn ý và lệnh](tv3/README.md)

## Phần 3 — Câu hỏi vấn đáp (10 điểm)

**Khi nào Eligible Recall tăng trong khi End-to-End Recall giảm?**

Eligible Recall chỉ lấy các dương tính đủ điều kiện, với mẫu số `TP + FN`. End-to-End Recall tính mọi dương tính, với mẫu số `TP + FN + held_positive`. Ví dụ ban đầu có 8 TP và 2 FN, cả hai recall đều là 80%. Nếu một TP và hai FN chuyển sang `HOLD`, Eligible Recall tăng lên `7/7 = 100%` trong khi End-to-End Recall giảm còn `7/10 = 70%`. Trên Validation thực tế ở ngưỡng `1.50`, bốn dương tính bị giữ làm hai recall lần lượt là `85/86 = 98,84%` và `85/90 = 94,44%`. Chi phí vẫn tính 10 đơn vị cho mỗi `HOLD`.

**Vì sao chọn `1.50` dù có nhiều FP hơn `2.00`?**

`1.50` tránh thêm ba FN, tiết kiệm 150 đơn vị. Chín FP và mười hai lượt review tăng thêm tốn 114 đơn vị. Vì số ca `HOLD` bằng nhau, chi phí ròng giảm 36 đơn vị.

**Vì sao mốc 900 giây và thứ tự làm tròn ảnh hưởng đến tuyến?**

900 giây vẫn đủ điều kiện. Độ trễ lớn hơn 900 giây chuyển quan sát sang `HOLD` bất kể điểm. Với quan sát đúng hạn, hợp đồng so điểm đã làm tròn với ngưỡng. Điểm làm tròn bằng ngưỡng được `ALERT`.

**Khai báo hỗ trợ.** Codex hỗ trợ triển khai hai hàm T2, xây dựng kiểm thử biên, chạy và đối chiếu hiệu chỉnh, và soạn hồ sơ này từ các kết quả đã kiểm tra.
