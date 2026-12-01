# Báo cáo cá nhân Lab 4 — Role E

| Thông tin | Nội dung |
| --- | --- |
| Họ và tên | Nguyễn Tùng Dương |
| MSSV | 24022306 |
| Nhóm | `team-01` |
| Vai trò | Xác minh audit log, kiểm tra quyền analyst và tạo dashboard với OpenLineage |

## Đóng góp kỹ thuật (10 điểm)

Viết [`verify_audit`](../templates/audit_impl.py) bằng thư viện chuẩn Python. Hàm kiểm tra đủ tám trường, `seq` liên tục từ 1, và `prev_hash` khớp hash trước đó, bắt đầu bằng 64 số `0`. Mỗi hash được tính lại bằng SHA-256 trên JSON UTF-8 chuẩn hóa của entry sau khi bỏ trường `hash`. Hàm đối chiếu số entry và hash cuối với anchor đã lưu. Log rỗng chỉ hợp lệ với anchor chứa `count = 0` và hash cuối là 64 số `0`. Dữ liệu sai cấu trúc hoặc sai kiểu trả `False`.

| Yêu cầu của đề | Kết quả và bằng chứng |
| --- | --- |
| G02 — `viewer-review` với quyền analyst | HTTP `403`, `role required: reviewer`. Quyết định, outbox và ticket giữ nguyên. Audit sandbox chung ghi `DENIED` ở `seq` 631 và 632. [Phản hồi sandbox chung](../work/role_e/g02_group_check.json) · [Kiểm tra đối chứng](../work/G02.json) |
| G12 — `audit_challenge` | **4/4**. Bản gốc trả `True`. Bản sửa entry, bản cắt đuôi và bản băm lại toàn chuỗi với anchor cũ đều trả `False`. [Kết quả G12](../work/audit_challenge.json) · [Snapshot cuối](../work/final_snapshot.json) · [Anchor 670 entry](../work/ta_anchor.json) |
| T5 — `build_dashboard` và OpenLineage | Dashboard đủ **6 mục**, có 600 quyết định và 3 ticket. Cả ba ticket đối chiếu được với CSV gốc. Callback p95 là **1,057 giây** từ sáu batch Spark đã lưu. OpenLineage có đúng một cặp `START`/`COMPLETE` cùng `runId`. [Dashboard](../work/dashboard.html) · [Tóm tắt](../work/dashboard_summary.json) · [OpenLineage](../work/lineage_dashboard.jsonl) |
| Kiểm thử mã nguồn | Bốn test audit kiểm tra chuỗi có Unicode, log rỗng, entry sai định dạng và anchor sai. Cả 43 unit test của Lab 4 đều qua. [Test của E](../tests/test_audit.py) · [Bảng đóng góp](../templates/contributions.csv) |

### Kiểm tra chéo phần bàn giao của D

E xác minh cặp snapshot và anchor do Đàm Quang Tiến (Role D) bàn giao, rồi đối chiếu kết quả G11 với snapshot cuối. Lần retry giao 3 job và tái sử dụng 1 ticket đã commit. Lần dispatch lặp giao 0 job. Snapshot cuối có đúng 3 ticket phân biệt, cả ba nối được với quyết định, audit và dòng CSV gốc. [Kết quả retry](../work/recovered.json) · [Dispatch lặp](../work/repeated.json) · [Snapshot cuối](../work/final_snapshot.json)

Ví dụ `L4T000461` ở dòng nguồn `461` trong [part-002.csv](../data/events/test/part-002.csv) được `member-D` duyệt tại audit `#660` và dispatch tại `#668`, tạo `TICKET-53f7d9f38eace65d`.

Các lệnh sau chạy từ `Lab4-Student-Starter` với cặp snapshot và anchor đã bàn giao.

```powershell
python -B -m unittest discover -s tests -v
python -B tools/audit_challenge.py --snapshot work/final_snapshot.json --anchor work/ta_anchor.json
python -B tools/build_dashboard.py --snapshot work/final_snapshot.json --anchor work/ta_anchor.json
```

## Demo cá nhân 2 phút (10 điểm)

Mở trước kết quả G02, mã `verify_audit`, kết quả G12, dashboard và OpenLineage. Demo dùng bằng chứng đã lưu từ sandbox của nhóm.

### 0:00–0:25 · Kiểm tra quyền analyst

**Thao tác.** Mở [kết quả G02](../work/role_e/g02_group_check.json), chỉ vào `observed: 403` và `role required: reviewer`.

> Em là Nguyễn Tùng Dương, MSSV 24022306, phụ trách Role E. Ở G02, analyst có quyền đọc. Khi analyst thử duyệt, server trả HTTP 403 và ghi `DENIED` vào audit. Quyết định, outbox và ticket giữ nguyên.

### 0:25–0:55 · Giải thích mã audit

**Thao tác.** Mở [`verify_audit`](../templates/audit_impl.py) và [anchor](../work/ta_anchor.json). Chỉ vào phép kiểm tra `prev_hash` và phép đối chiếu hash cuối.

> Hàm kiểm tra thứ tự `seq` và hash của entry trước. Với mỗi entry, em bỏ trường `hash`, chuẩn hóa JSON rồi tính lại SHA-256. Cuối cùng, hàm đối chiếu số entry và hash cuối với anchor đã lưu. Snapshot do D bàn giao có 670 entry.

### 0:55–1:25 · Cho xem kết quả G12

**Thao tác.** Mở [kết quả G12](../work/audit_challenge.json). Chỉ lần lượt vào bốn giá trị `observed`.

> G12 đạt cả bốn ca. Bản gốc trả `True`. Bản sửa một entry, bản cắt đuôi và bản băm lại toàn chuỗi đều trả `False`. Ở ca băm lại, các liên kết trong chuỗi có thể khớp, nhưng hash cuối đã khác `last_hash` trong anchor cũ.

### 1:25–2:00 · Truy vết ticket và đối chiếu OpenLineage

**Thao tác.** Trong mục *Auditable action trace* của [dashboard](../work/dashboard.html), tìm `L4T000461`. Sau đó mở [OpenLineage](../work/lineage_dashboard.jsonl), chỉ vào `runId` của hai sự kiện.

> Dashboard có 600 quyết định và 3 ticket. Em đối chiếu phần bàn giao của D bằng cách lần từng ticket về CSV. Ví dụ, dòng nguồn 461 có mã `L4T000461`, được D duyệt và tạo ticket có hậu tố `53f7d9f38eace65d`. Trong OpenLineage, `START` và `COMPLETE` có cùng `runId`, nên đây là hai sự kiện của cùng một lượt tạo dashboard.

## Câu hỏi bảo vệ (10 điểm)

**Nếu một người sửa entry đầu tiên rồi băm lại cả chuỗi, hệ thống phát hiện bằng cách nào?**

Các liên kết `prev_hash` trong bản sửa có thể khớp lại, nhưng hash cuối thay đổi. `verify_audit` đối chiếu hash cuối mới với `last_hash` trong anchor được lưu độc lập trước đó, nên phát hiện được bản sửa. Nếu chỉ cắt đuôi, `count` cũng lệch. G12 giữ nguyên anchor trong cả bốn phép thử.
