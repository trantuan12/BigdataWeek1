# Lab 3 — Lakehouse Processing & Analytics (Nhóm `bd-g10`)

## 1. Báo cáo nhóm, phương pháp, các bước thực hiện và bảng đóng góp thành viên

### 1.1 Phương pháp thực hiện
Dự án triển khai kiến trúc **Medallion Lakehouse (Bronze → Silver → Gold)** trên cụm **Apache Spark 4.0.1** (1 driver + 2 worker containers), **Delta Lake 4.0.1** và **MinIO S3A** dùng chung:
- **Kiểm soát đầu vào trước khi ghi (Validate-before-write):** Toàn bộ tệp dữ liệu và lược đồ được kiểm định byte/SHA-256 theo `trusted_lab3_inputs.json`; mọi lô đột biến sai miền giá trị, thiếu trường bắt buộc hoặc thừa cột hạn chế đều bị từ chối ở cấp độ toàn lô (`writes_performed = 0`).
- **Tách biệt ngữ nghĩa 3 tầng & Truy vết nguồn gốc:** `Bronze` lưu biên nhận vật lý bất biến `(source_object, source_row, source_sha256)`; `Silver` giữ 1 bản ghi hiện hành / `record_id` với ngày lịch chuẩn UTC (`event_date`) và giữ nguyên các quan sát trễ hợp lệ (`is_late`); `Gold` tổng hợp 11 cột bảo toàn thành phần cộng tính (`sum_temperature_c`, `n_observations`) từ một snapshot `Silver` ghim tường minh (`versionAsOf`).
- **Kỷ luật Single-Writer & Manifest-Last:** Mỗi thao tác ghi Delta chạy tuần tự từ một driver duy nhất; bước phát hành chỉ tạo `release_manifest.json` và `snapshot_binding.json` sau khi các kiểm định kỹ thuật và 5 gate kiểm duyệt đều vượt qua.

### 1.2 Quy trình 5 bước thực hiện (tương ứng 5 Task)
1. **Bước 1 — Tiếp nhận & kiểm tra hạ tầng (`preflight` / Task 1):** Xác thực 16 tệp đầu vào, danh tính logic handoff 9.610 dòng, cấu hình Spark/Delta 4.0.1 + Java 17 + S3A, chạy Delta schema rejection probe và worker placement probe.
2. **Bước 2 — Khởi tạo 3 tầng bảng Lakehouse (`bootstrap` / Task 2):** Tạo `Bronze v0`, `Silver v0` (9.610 dòng) và cài đặt `build_gold` tạo `Gold v0` (16 nhóm site/ngày, 11 cột).
3. **Bước 3 — Xử lý lô sửa đổi tăng cường & Replay (`incremental` / Task 3):** Cài đặt `choose_revisions` chọn 130 winners từ 140 dòng Batch 02 và `merge_silver` tạo `Silver v1` (9.710 dòng) + `Gold v1` (20 nhóm); kiểm chứng Bronze/Silver replay lũy đẳng (`Silver v2`), Time Travel `versionAsOf=0` và từ chối 3 batch lỗi.
4. **Bước 4 — Phân tích SQL, biểu đồ & thí nghiệm A/B (`analytics` & `benchmark` / Task 4):** Chạy Q1–Q3, vẽ 2 biểu đồ có phiên bản nguồn, cài đặt `benchmark_query` và đo 6 lượt A–B, B–A, A–B trên 971.000 dòng nhân bản tách khỏi Gold vận hành.
5. **Bước 5 — Ràng buộc phát hành & Review độc lập (`release` & `verify` / Task 5):** Cài đặt `validate_release_binding`, kiểm định 5 gate bắt buộc + 35 ca từ chối bổ sung, tái tính độc lập Gold v1, kiểm tra Catalog (`catalog.json`) và OpenLineage (`lineage.jsonl`), lập biên bản `release_review.json`.

### 1.3 Bảng đóng góp thành viên

| Role | Thành viên | MSSV | Nhiệm vụ chính (Task) | Tệp mã nguồn / công cụ phụ trách | Kiểm tra chéo độc lập | Hồ sơ cá nhân |
| :---: | :--- | :---: | :--- | :--- | :--- | :--- |
| **A** | Trần Anh Tuấn | `24022484` | **Task 1:** Kiểm tra toàn vẹn 16 input, danh tính handoff, runtime Spark/Delta, schema probe & worker probe | `tools/check_role_a.py`, `config/team.json`, `src/session.py` | Tái lập truy vết nguồn gốc → Silver v1 / Gold v1 của Role E (`A_CHECK_E`) | [24022484_TranAnhTuan_RoleA.md](individual/24022484_TranAnhTuan_RoleA.md) |
| **B** | Lê Ngọc Minh Cường | `24022277` | **Task 2:** Mô hình hóa Bronze/Silver/Gold, cài đặt `build_gold` 11 cột, kiểm định bảo toàn & rollup trọng số `B01`–`B04` | `templates/student_impl.py:build_gold`, `schemas/gold_schema.json`, `tools/check_role_b.py`, `tests/test_role_b_gold.py` | Kiểm tra quyết định stale/tied, bảng chân trị SQL & độ nhạy Gold của Role C (`B_CHECK_C`) | [24022277_LeNgocMinhCuong_RoleB.md](individual/24022277_LeNgocMinhCuong_RoleB.md) |
| **C** | Nguyễn Tùng Dương | `24022306` | **Task 3:** Cài đặt `choose_revisions` & `merge_silver`, phá hòa tất định, lũy đẳng replay, Time Travel & batch lỗi (`M01`–`M08`) | `templates/student_impl.py:choose_revisions`, `merge_silver`, `tools/check_role_c.py`, `tests/test_role_c_revisions.py` | Kiểm tra tương đương 6 lần đo A/B với 100× Gold của Role D (`C_CHECK_D`) | [24022306_NguyenTungDuong_RoleC.md](individual/24022306_NguyenTungDuong_RoleC.md) |
| **D** | Đàm Quang Tiến | `24022463` | **Task 4:** Truy vấn SQL Q1–Q3, 2 biểu đồ phiên bản, cài đặt `benchmark_query` & thí nghiệm bố trí A/B | `templates/student_impl.py:benchmark_query`, `tools/analytics_and_dashboard.py`, `sql/`, `tools/check_role_d.py` | Kiểm tra mẫu số quan sát & trung bình có trọng số của `build_gold` (`D_CHECK_B`) | [24022463_DamQuangTien_RoleD.md](individual/24022463_DamQuangTien_RoleD.md) |
| **E** | Lê Toàn | `24022466` | **Task 5:** Cài đặt `validate_release_binding`, 5 gate + 35 ca biên, review Gold độc lập, Catalog & Lineage | `templates/student_impl.py:validate_release_binding`, `tools/check_role_e.py`, `tests/test_role_e_review.py` | Xác thực byte 16 input, danh tính handoff & Silver v0 của Role A (`E_CHECK_A`) | [24022466_LeToan_RoleE.md](individual/24022466_LeToan_RoleE.md) |

Xem chi tiết bảng đóng góp chuẩn tại [contributions.csv](contributions.csv), kiểm tra chéo tại [manual_checks.csv](manual_checks.csv), báo cáo nhóm tại [experiment_report.md](experiment_report.md) và tổng hợp kiểm tra tại [KIEM_TRA_ROLE_A_E.md](KIEM_TRA_ROLE_A_E.md).

---

## 2. Danh mục các file cấu hình triển khai

| Tệp / Thư mục | Vai trò trong triển khai hệ thống |
| :--- | :--- |
| [compose.yaml](compose.yaml) | Định nghĩa 6 container Docker: `objects` (MinIO S3A), `spark-master`, `spark-worker-1`, `spark-worker-2`, `driver` (`lab3-driver`) và `history` (Spark History Server) |
| [Setup-Lab3.ps1](Setup-Lab3.ps1) | Script PowerShell tạo khóa bí mật `.env` (`LAB3_ACCESS_KEY`, `LAB3_SECRET_KEY`) và build 2 Docker image (`lab3-spark-runtime:4.0.1`, `lab3-minio`) |
| [Run-Lab3.ps1](Run-Lab3.ps1) | Script điều phối chạy tuần tự từng bước hoặc toàn bộ pipeline (`preflight`, `bootstrap`, `incremental`, `analytics`, `benchmark`, `release`, `verify`, `package`) |
| [config/team.json](config/team.json) | Cấu hình nhóm (`bd-g10`), `run_label` (`roleD-20261101`), `spark_master`, `lakehouse_root` (`s3a://...`), `s3_endpoint`, `shuffle_partitions=8`, `benchmark_copies=100` |
| [config/local.json](config/local.json), [config/cluster.example.json](config/cluster.example.json) | Mẫu cấu hình chạy local (`local[2]`) và cụm phân tán tham khảo |
| [infrastructure/Dockerfile](infrastructure/Dockerfile), [infrastructure/Minio.Dockerfile](infrastructure/Minio.Dockerfile) | Dockerfile dựng môi trường Python 3.11 + OpenJDK 17 + Spark/Delta 4.0.1 + Hadoop-AWS JARs và build MinIO từ mã nguồn cố định commit |
| [infrastructure/requirements.txt](infrastructure/requirements.txt), [requirements.txt](requirements.txt) | Ghim phiên bản thư viện Python (`pyspark==4.0.1`, `delta-spark==4.0.1`, `boto3==1.43.111`, `jsonschema==4.26.0`, `matplotlib==3.10.7`) |
| [schemas/gold_schema.json](schemas/gold_schema.json), [schemas/openlineage/OpenLineage-2-0-2.json](schemas/openlineage/OpenLineage-2-0-2.json) | Lược đồ 11 cột chuẩn của bảng Gold và lược đồ OpenLineage 2.0.2 |
| [.dockerignore](.dockerignore), [.gitattributes](.gitattributes) | Loại trừ tệp tạm khi build Docker và khóa định dạng LF cho dữ liệu/manifest nhạy cảm SHA-256 |

---

## 3. Kết quả và minh chứng thực hiện 5 Task (Ảnh chụp, Log/Output, File kết quả)

| Task | Kết quả đạt được | Ảnh chụp minh họa | Log / Output | File kết quả chính |
| :---: | :--- | :--- | :--- | :--- |
| **Task 1 (Role A)** | 16/16 tệp khớp SHA-256; Handoff 9.610 dòng hợp lệ; Delta từ chối cột lạ (`AnalysisException`); chạy trên 2 worker container (`16/16` kiểm tra PASS) | [spark_master_ui.png](evidence/screenshots/spark_master_ui.png), [cli_verification_summary.png](evidence/screenshots/cli_verification_summary.png) | [preflight.log](evidence/logs/preflight.log), [check_role_A.log](evidence/logs/check_role_A.log) | [role_A_check.json](evidence/role_A_check.json), [input_integrity.json](evidence/input_integrity.json), [delta_schema_probe.json](evidence/delta_schema_probe.json), [worker_probe.json](evidence/worker_probe.json) |
| **Task 2 (Role B)** | Khởi tạo Bronze/Silver/Gold; `build_gold` đạt chuẩn 11 cột; bảo toàn tuyệt đối ở v0 (9.610) & v1 (9.710, `222930.50 °C`); `B_CHECK_C` (`14/14` kiểm tra PASS, 5/5 unit tests PASS) | [minio_lakehouse_tables.png](evidence/screenshots/minio_lakehouse_tables.png), [cli_verification_summary.png](evidence/screenshots/cli_verification_summary.png) | [bootstrap.log](evidence/logs/bootstrap.log), [verify_live.log](evidence/logs/verify_live.log) | [role_B_check.json](evidence/role_B_check.json), [role_B_gold_model.json](evidence/role_B_gold_model.json), [gold_baseline.json](evidence/gold_baseline.json), [gold_after_batch02.json](evidence/gold_after_batch02.json) |
| **Task 3 (Role C)** | 140 dòng → 130 winners (100 inserted, 20 updated_newer, 10 unchanged_stale); Bronze/Silver replay lũy đẳng (`v2`); Time travel `v0`; từ chối 3 batch lỗi; `C_CHECK_D` (`13/13` kiểm tra PASS) | [minio_lakehouse_tables.png](evidence/screenshots/minio_lakehouse_tables.png), [spark_history_ui.png](evidence/screenshots/spark_history_ui.png) | [incremental.log](evidence/logs/incremental.log), [verify_live.log](evidence/logs/verify_live.log) | [role_C_check.json](evidence/role_C_check.json), [incremental.json](evidence/incremental.json), [revision_decisions.json](evidence/revision_decisions.json), [input_contract_tests.json](evidence/input_contract_tests.json) |
| **Task 4 (Role D)** | Q1 (20 dòng), Q2 (5 ngày), Q3 (20 dòng); 2 biểu đồ PNG; Benchmark A (median `1.871s`, 32 file) vs B (median `0.859s`, 1 file, speedup `2.18×`); `D_CHECK_B` (`10/10` kiểm tra PASS) | [daily_mean.png](evidence/daily_mean.png), [late_fraction.png](evidence/late_fraction.png), [spark_history_ui.png](evidence/screenshots/spark_history_ui.png) | [analytics.log](evidence/logs/analytics.log), [benchmark.log](evidence/logs/benchmark.log), [check_role_D.log](evidence/logs/check_role_D.log) | [role_D_check.json](evidence/role_D_check.json), [benchmark_report.json](evidence/benchmark_report.json), [benchmark_scan_metrics.json](evidence/benchmark_scan_metrics.json), [Q1_site_day.csv](evidence/Q1_site_day.csv), [Q2_weighted_day.csv](evidence/Q2_weighted_day.csv), [Q3_above25_rate.csv](evidence/Q3_above25_rate.csv) |
| **Task 5 (Role E)** | `validate_release_binding` đạt 5 gate + 35 ca thiếu khóa; tái tính độc lập 20×11 trường Gold v1; xác thực Catalog & OpenLineage (`16/16` kiểm tra PASS, `TECHNICAL_CANDIDATE_REVIEW_PASSED`) | [cli_verification_summary.png](evidence/screenshots/cli_verification_summary.png), [minio_lakehouse_tables.png](evidence/screenshots/minio_lakehouse_tables.png) | [release.log](evidence/logs/release.log), [check_role_E.log](evidence/logs/check_role_E.log) | [role_E_check.json](evidence/role_E_check.json), [release_review.json](evidence/release_review.json), [catalog.json](evidence/release_candidate/catalog.json), [release_manifest.json](evidence/release_candidate/release_manifest.json), [lineage.jsonl](evidence/lineage.jsonl) |

### Ảnh chụp minh họa triển khai và kết quả trên cụm Docker thực tế

![Spark Master UI — 2 Worker ALIVE](evidence/screenshots/spark_master_ui.png)

![MinIO Console — Các tầng bảng Delta Bronze/Silver/Gold](evidence/screenshots/minio_lakehouse_tables.png)

![Spark History Server — Danh sách Application và SQL Executions](evidence/screenshots/spark_history_ui.png)

![Tổng hợp kết quả kiểm tra CLI 5 Task trên Docker](evidence/screenshots/cli_verification_summary.png)

![Biểu đồ trung bình nhiệt độ theo ngày có trọng số](evidence/daily_mean.png)

![Biểu đồ tỷ lệ quan sát đến muộn](evidence/late_fraction.png)

### Kiểm tra phần E

Hồ sơ E dùng cùng bố cục đánh giá cá nhân với A–D tại [individual/24022466_LeToan_RoleE.md](individual/24022466_LeToan_RoleE.md). Hàm `validate_release_binding` nằm trong `templates/student_impl.py`; catalog và candidate do bước `release` xuất. Công cụ `tools/check_role_e.py` đối chiếu snapshot, catalog, lineage và hai archive mã nguồn của incremental và release validator theo từng hash riêng.

Chạy kiểm thử metadata và review E từ thư mục `bigdata3` bằng `python -B -m unittest discover -s tests -p "test_release_binding.py"` và `python -B -m unittest discover -s tests -p "test_role_e_review.py"`. Khi runtime và snapshot của nhóm sẵn sàng, chạy `python tools/check_role_e.py --config config/team.json --trusted-manifest /instructor/trusted_lab3_inputs.json` trong driver.
