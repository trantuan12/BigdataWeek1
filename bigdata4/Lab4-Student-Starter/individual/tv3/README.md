# Lab 4 phần C — Lê Toàn (TV3, 24022466)

[Báo cáo cá nhân và câu hỏi vấn đáp](../24022466_LeToan_RoleC.md)

## Kết quả T2

- [Mã chấm điểm và tính chỉ số](../../templates/decision_impl.py) thực hiện `score_event` và `evaluate` theo `decision_contract.json`.
- [Báo cáo Validation](validation_report.json) chứa 17 chỉ số cho từng cấu hình, gồm 5 ngưỡng và hai phương án đối chứng `never_alert` và `temperature_ge_30`. [Dự đoán Validation](validation_predictions.json) ghi lại điểm, tuyến và lý do của 600 bản ghi ở ngưỡng được chọn.
- [Candidate policy tạm](candidate_policy.json) là kết quả của CLI `calibrate` với [mô-đun chạy lại Validation](replay_validation_impl.py). Mô-đun này gọi trực tiếp hai hàm TV3 và đọc [baseline tham chiếu](baseline.json) đã tính từ 9.710 bản ghi Silver `course-fallback` cho 20 cảm biến. `decision_code_sha256` trong JSON là hash của mô-đun chạy lại. Hash ở `contributions.csv` là hash của template chung tại thời điểm bàn giao TV3.
- Lượt T2 dùng `team-01` theo `config/local.json` và nhãn ngày 2026-02-10. Nhóm đã tích hợp baseline của TV2 và khóa ngữ nghĩa của TV4, hiệu chỉnh lại rồi khóa policy. [Báo cáo tích hợp](../../work/validation_report.json) · [Policy của nhóm](../../work/candidate_policy.json) · [Biên nhận khóa](../../work/lock_receipt.json)

## Demo cá nhân trong 2 phút

1. **0:00–0:40. Chấm điểm và phân tuyến.** Mở `score_event`, giải thích thứ tự xét baseline, kiểm tra nhiệt độ, chấm điểm hai phía và xét độ trễ. Dùng test nhiệt độ lạnh `15.000001`, median `20.00`, scale `2.000000` để cho thấy điểm làm tròn `2.500000` được `ALERT` tại đúng 900 giây. Với độ trễ `900.5` giây, tuyến chuyển thành `HOLD` và giữ điểm.
2. **0:40–1:20. Đọc bảng Validation.** Mở `validation_report.json`, chỉ ra ngưỡng `1.50` có chi phí thấp nhất, 804 đơn vị. Với `2.00`, số cảnh báo sai ít hơn 9, nhưng có thêm 3 ca dương tính bị bỏ sót. Hệ số 50 cho mỗi FN làm tổng chi phí của `2.00` cao hơn 36 đơn vị.
3. **1:20–2:00. Trả lời câu hỏi về hai recall.** Ở `1.50`, có 86 ca dương tính đủ điều kiện, trong đó phát hiện 85. Bốn ca dương tính bị giữ làm mẫu số toàn luồng tăng lên 90, nên hai recall lần lượt là `85/86` và `85/90`. Trong ví dụ giả định ban đầu có 8 TP và 2 FN, cả hai recall là 80%. Nếu chuyển 1 TP và 2 FN sang `HOLD`, Eligible Recall tăng lên `7/7 = 100%` nhưng End-to-End Recall giảm còn `7/10 = 70%`. Proxy vẫn tính chi phí cho cả ba ca `HOLD`.

Chạy các kiểm tra TV3 từ thư mục `Lab4-Student-Starter`.

```powershell
python -m unittest discover -s tests -p test_role_c.py -v
```

Chạy lại lượt T2 với baseline tham chiếu và lưu kết quả vào thư mục tạm.

```powershell
python tools/run_lab.py calibrate --trusted-manifest manifests/inputs_convenience.json --team team-01 --impl individual/tv3/replay_validation_impl.py --out (Join-Path $env:TEMP 'lab4-tv3-validation')
```

Chạy lại trên mã nhóm đã tích hợp và ghi kết quả vào thư mục tạm.

```powershell
python -m unittest discover -s tests -v
python tools/run_lab.py calibrate --trusted-manifest manifests/inputs_convenience.json --team team-01 --out (Join-Path $env:TEMP 'lab4-tv3-integrated')
```
