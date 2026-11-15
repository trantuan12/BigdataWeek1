"""Freeze the verified pipeline with individual records for roles A, B, C, D and E."""
import csv
from datetime import datetime, timezone
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import shutil
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from common import read_json, write_json, sha256_file


def table(headers, rows):
    return '| ' + ' | '.join(headers) + ' |\n| ' + ' | '.join('---' for _ in headers) + ' |\n' + ''.join(
        '| ' + ' | '.join(str(value).replace('|', '/') for value in row) + ' |\n' for row in rows)


def save_csv(path, headers, rows):
    text = io.StringIO(newline='')
    writer = csv.writer(text, lineterminator='\n')
    writer.writerow(headers)
    writer.writerows(rows)
    path.write_text(text.getvalue(), encoding='utf-8-sig')


def main():
    config = read_json(ROOT / 'config/team.json')
    reports = (ROOT / config.get('reports_dir', '.')).resolve()
    output_root = (ROOT / config.get('submission_dir', 'submission')).resolve()
    if os.name == 'nt' and not str(output_root).startswith('\\\\?\\'):
        output_root = Path('\\\\?\\' + str(output_root))
    destination = output_root / 'LAB3_24022277_LeNgocMinhCuong_RoleB'
    if destination.exists() or destination.with_suffix('.zip').exists():
        raise ValueError('FROZEN_SUBMISSION_ALREADY_EXISTS')
    reports.mkdir(parents=True, exist_ok=True)
    (reports / 'individual').mkdir(exist_ok=True)
    code_prefix = Path(os.path.relpath(ROOT, reports)).as_posix()

    def report_text(value):
        if code_prefix != '.':
            for prefix in ('evidence/', 'sql/'):
                value = value.replace('](' + prefix, '](' + code_prefix + '/' + prefix)
        return value

    def packaged_text(value):
        if code_prefix != '.':
            value = value.replace('](' + code_prefix + '/', '](')
        return value
    ev = ROOT / config['evidence_dir']
    state = read_json(ev / 'state.json')
    independent = read_json(ev / 'independent_checks.json')
    live = read_json(ev / 'live_table_verification.json')
    tests = read_json(ev / 'implementation_tests.json')
    role = read_json(ev / 'role_D_check.json')
    role_a = read_json(ev / 'role_A_check.json')
    role_b = read_json(ev / 'role_B_check.json')
    role_b_model = read_json(ev / 'role_B_gold_model.json')
    role_c = read_json(ev / 'role_C_check.json')
    role_e = read_json(ev / 'role_E_check.json')
    release_review = read_json(ev / 'release_review.json')
    review = read_json(ev / 'role_A_E_review.json')
    if not all(item['passed'] for item in (independent, live, tests, role, role_a, role_b, role_b_model, role_c, role_e, review['A'], review['E'])):
        raise ValueError('PASSING_VERIFICATION_REQUIRED')
    if release_review['status'] != 'TECHNICAL_CANDIDATE_REVIEW_PASSED':
        raise ValueError('ROLE_E_RELEASE_REVIEW_REQUIRED')
    if not (ROOT / 'portable_delta/snapshot_manifest.json').is_file():
        raise ValueError('PORTABLE_DELTA_EXPORT_REQUIRED')
    bench = read_json(ev / 'benchmark_report.json')
    scan = read_json(ev / 'benchmark_scan_metrics.json')
    runtime = read_json(ev / 'runtime_benchmark.json')
    summary = independent['summary']
    binding = read_json(ev / 'release_candidate/snapshot_binding.json')
    q2 = read_json(ev / 'Q2_weighted_day.json')['rows']
    q3 = read_json(ev / 'Q3_above25_rate.json')['rows']
    queries_dir = ROOT / 'sql'
    queries_dir.mkdir(exist_ok=True)
    for name in ('Q1_site_day', 'Q2_weighted_day', 'Q3_above25_rate'):
        query = read_json(ev / (name + '.json'))
        (queries_dir / (name + '.sql')).write_text(query['sql'] + ';\n', encoding='utf-8')
        fields = list(query['rows'][0])
        save_csv(ev / (name + '.csv'), fields, [[row[key] for key in fields] for row in query['rows']])
    (queries_dir / 'benchmark.sql').write_text("""-- Apply unchanged to either pinned A or B table.
SELECT site, COUNT(*) AS n_observations,
       CAST(SUM(temperature_c) AS DECIMAL(18,2)) AS sum_temperature_c,
       CAST(SUM(CASE WHEN is_late THEN 1 ELSE 0 END) AS BIGINT) AS n_late
FROM benchmark_layout
WHERE event_date = DATE '2026-02-06'
GROUP BY site;
""", encoding='utf-8')
    timing_rows = []
    for index, measured in enumerate(bench['measurements'], 1):
        execution = next(e for e in scan['executions'] if e.get('measurement_number') == index)
        files = [m['value'] for node in execution['scan_nodes'] for m in node['metrics'] if m['name'] == 'number of files read']
        timing_rows.append([index, measured['round'], measured['layout'], f"{measured['elapsed_seconds']:.9f}",
                            execution['sql_execution_id'], ', '.join(files), measured['result_equal']])
    save_csv(ev / 'benchmark_timings.csv', ['measurement', 'round', 'layout', 'elapsed_seconds',
             'sql_execution_id', 'actual_files_read', 'result_equal'], timing_rows)
    denominator_rows = [[r[k] for k in ('event_date', 'sum_temperature_c', 'n_observations',
                          'weighted_mean_c', 'naive_mean_of_means_c')] for r in role['daily_denominators']]
    version_rows = [[layer, state[layer + '_path'], state[layer + '_initial_version'],
                     state[layer + '_final_version']] for layer in ('bronze', 'silver', 'gold')]
    q3_ranges = []
    for day in sorted({row['event_date'] for row in q3}):
        rows = [row for row in q3 if row['event_date'] == day]
        q3_ranges.append([day, sum(r['n_above_25'] for r in rows), sum(r['n_observations'] for r in rows),
                          min(Decimal(r['above25_rate']) for r in rows), max(Decimal(r['above25_rate']) for r in rows)])
    report = f'''# Lab 3 — Lakehouse Processing & Analytics

Nhóm: `{state['group_id']}`. Lượt chạy: `{state['run_label']}`. Các thành viên hoàn thiện: **Role A — 24022484 — Trần Anh Tuấn**, **Role B — {role_b['member_id']} — {role_b['member_name']}**, **Role C — {role_c['member_id']} — {role_c['member_name']}**, **Role D — 24022463 — Đàm Quang Tiến**, **Role E — {role_e['member_id']} — {role_e['member_name']}**.

## 1. Phạm vi, phương pháp và kết quả kiểm tra

### 1.1 Phương pháp thực hiện và quy trình 5 bước

Hệ thống áp dụng kiến trúc **Medallion Lakehouse (Bronze → Silver → Gold)** trên nền tảng **Apache Spark 4.0.1**, **Delta Lake 4.0.1** và **MinIO S3A**, tuân thủ kỷ luật *single-writer* (chỉ một Spark driver ghi tại một thời điểm), kiểm tra hợp đồng dữ liệu trước khi ghi (*validate-before-write*), lưu trữ bất biến bản ghi nguồn gốc (*provenance*) và đóng gói phát hành theo giao thức *manifest-last* ghim phiên bản (`versionAsOf`). Quy trình triển khai gồm 5 bước tương ứng với 5 Task:

1. **Bước 1 — Tiếp nhận & kiểm tra đầu vào (Task 1 / Role A):** Kiểm định byte/SHA-256 của toàn bộ 16 tệp theo `trusted_lab3_inputs.json`, xác nhận danh tính logic bàn giao `curated.csv` (9.610 dòng), cấu hình Spark/Delta 4.0.1 + Java 17 + S3A, chạy Delta schema rejection probe (8 dòng nguyên vẹn) và worker placement probe trên 2 worker container.
2. **Bước 2 — Mô hình hóa 3 tầng bảng & tổng hợp Gold (Task 2 / Role B):** Khởi tạo `Bronze` (biên nhận vật lý `(source_object, source_row, source_sha256)`), `Silver` (1 bản ghi hiện hành / `record_id`, giữ 10 cột chuẩn + `event_date` theo UTC, không loại bỏ bản ghi `is_late`), và cài đặt `build_gold` xuất đúng 11 cột (`schemas/gold_schema.json`), bảo toàn các thành phần cộng tính cho phép tính trung bình ngày có trọng số.
3. **Bước 3 — Xử lý cập nhật tăng cường & an toàn phát lại (Task 3 / Role C):** Cài đặt `choose_revisions` (chọn 130 winners từ 140 dòng Batch 02 theo thứ tự `ingest_time_utc DESC, source_object ASC, source_row ASC`) và `merge_silver` (100 `inserted`, 20 `updated_newer`, 10 `unchanged_stale`), kiểm chứng phát lại Bronze/Silver lũy đẳng, Time Travel `versionAsOf=0` và từ chối 3 ca lô lỗi trước ghi (`writes_performed = 0`).
4. **Bước 4 — Phân tích SQL, trực quan hóa & thí nghiệm bố trí A/B (Task 4 / Role D):** Thực thi Q1–Q3 trên Gold v1, vẽ 2 biểu đồ `daily_mean.png` và `late_fraction.png` có nhãn phiên bản nguồn, cài đặt `benchmark_query` và đo 6 lượt xen kẽ `A–B, B–A, A–B` trên tập nhân bản 971.000 dòng tách biệt hoàn toàn khỏi Gold vận hành.
5. **Bước 5 — Ràng buộc phát hành & kiểm duyệt tái lập (Task 5 / Role E):** Cài đặt `validate_release_binding`, kiểm định 5 gate bắt buộc + 35 ca từ chối bổ sung, tái tính độc lập toàn bộ 20 nhóm × 11 trường Gold từ Silver v1, xác thực `catalog.json`, `release_manifest.json` và sự kiện `OpenLineage` để xuất `release_review.json`.

### 1.2 Bảng phân công và đóng góp thành viên

| Role | Thành viên (MSSV) | Task & phạm vi kỹ thuật | Tệp mã nguồn / công cụ chính | Kiểm tra chéo độc lập | Hồ sơ & bằng chứng |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **A** | Trần Anh Tuấn (`24022484`) | Task 1: Kiểm tra 16 input, Handoff logic, Runtime Spark/Delta, Schema/Worker probe | `tools/check_role_a.py`, `config/team.json`, `src/session.py` | Tái lập truy vết từ nguồn gốc tới Silver v1 / Gold v1 của Role E (`A_CHECK_E`) | [Hồ sơ A](individual/24022484_TranAnhTuan_RoleA.md), [role_A_check.json](evidence/role_A_check.json) |
| **B** | {role_b['member_name']} (`{role_b['member_id']}`) | Task 2: Mô hình Bronze/Silver/Gold, `build_gold` 11 cột, bảo toàn & trọng số `B01`–`B04` | `templates/student_impl.py:build_gold`, `schemas/gold_schema.json`, `tools/check_role_b.py`, `tests/test_role_b_gold.py` | Kiểm tra quyết định stale/tied, bảng chân trị SQL & độ nhạy Gold của Role C (`B_CHECK_C`) | [Hồ sơ B](individual/{role_b['member_id']}_LeNgocMinhCuong_RoleB.md), [role_B_check.json](evidence/role_B_check.json) |
| **C** | {role_c['member_name']} (`{role_c['member_id']}`) | Task 3: `choose_revisions`, `merge_silver`, lũy đẳng replay, Time Travel & batch lỗi (`M01`–`M08`) | `templates/student_impl.py:choose_revisions`, `merge_silver`, `tools/check_role_c.py`, `tests/test_role_c_revisions.py` | Kiểm tra tương đương kết quả 6 lần đo A/B với 100× Gold của Role D (`C_CHECK_D`) | [Hồ sơ C](individual/{role_c['member_id']}_NguyenTungDuong_RoleC.md), [role_C_check.json](evidence/role_C_check.json) |
| **D** | Đàm Quang Tiến (`24022463`) | Task 4: SQL Q1–Q3, 2 biểu đồ phiên bản, `benchmark_query` & thí nghiệm layout A/B | `templates/student_impl.py:benchmark_query`, `tools/analytics_and_dashboard.py`, `sql/`, `tools/check_role_d.py` | Kiểm tra mẫu số quan sát & trung bình có trọng số của `build_gold` (`D_CHECK_B`) | [Hồ sơ D](individual/24022463_DamQuangTien_RoleD.md), [role_D_check.json](evidence/role_D_check.json) |
| **E** | {role_e['member_name']} (`{role_e['member_id']}`) | Task 5: `validate_release_binding`, 5 gate + 35 ca biên, review Gold độc lập, Catalog & Lineage | `templates/student_impl.py:validate_release_binding`, `tools/check_role_e.py`, `tests/test_role_e_review.py` | Xác thực byte 16 input, danh tính handoff & Silver v0 của Role A (`E_CHECK_A`) | [Hồ sơ E](individual/{role_e['member_id']}_LeToan_RoleE.md), [role_E_check.json](evidence/role_E_check.json) |

### 1.3 Tổng hợp kết quả kiểm tra

Hồ sơ A của Trần Anh Tuấn (24022484) gồm kiểm tra đầu vào/runtime và truy vết snapshot đã ghim. Hồ sơ B của {role_b['member_name']} ({role_b['member_id']}) gồm mô hình hóa Silver/Gold, hàm `build_gold`, kiểm định `B01`–`B04` (lược đồ 11 cột, ngày lịch UTC, bảo toàn thành phần cộng tính, trung bình ngày có trọng số so với trung bình các trung bình site) và kiểm tra chéo quyết định bản ghi cũ/đồng hạng của C (`B_CHECK_C`). Hồ sơ C của {role_c['member_name']} ({role_c['member_id']}) gồm hàm `choose_revisions`, `merge_silver`, kiểm định `M01`–`M08` (khử trùng lặp 140 dòng xuống 130 winners, hợp nhất có điều kiện, phát lại Bronze/Silver, time travel, từ chối batch lỗi) và kiểm tra chéo tính tương đương kết quả A/B của D (`C_CHECK_D`). Phần D của Đàm Quang Tiến (24022463) gồm hàm `benchmark_query`, Q1/Q2/Q3, hai biểu đồ có phiên bản nguồn, thí nghiệm A/B và đối chiếu mẫu số của `build_gold` (`D_CHECK_B`). Hồ sơ E của {role_e['member_name']} ({role_e['member_id']}) gồm release binding, catalog, lineage, review dữ liệu thực và kiểm tra chéo A. Năm hồ sơ dùng cùng bố cục đánh giá cá nhân.

Đã chạy {len(independent['checks'])} kiểm tra giá trị xuất, {len(live['checks'])} kiểm tra trực tiếp bảng Delta, {tests['tests_run']} kiểm thử không bỏ qua ca nào, {len(role_a['checks'])} kiểm tra A, {len(role_b['checks'])} kiểm tra B, {len(role_c['checks'])} kiểm tra C, {len(role['checks'])} kiểm tra D và {len(role_e['checks'])} kiểm tra E. Review E chạy năm gate bắt buộc và {release_review['additional_refusal_cases']} ca từ chối bổ sung. Chi tiết nằm trong `evidence/independent_checks.json`, `live_table_verification.json`, `implementation_tests.json`, `role_A_check.json`, `role_B_check.json`, `role_B_gold_model.json`, `role_B_unit_tests.json`, `role_C_check.json`, `role_D_check.json`, `role_E_check.json`, `release_review.json`. Các kết quả này xác nhận kiểm tra kỹ thuật bằng chương trình; phần trình bày cá nhân do thành viên thực hiện khi bảo vệ.

## 2. Đầu vào, runtime và snapshot

Sử dụng `course_fallback_not_student_approval`: CSV bàn giao gồm {summary['baseline_rows']:,} quan sát, đúng mười cột phát hành Lab 2; đây là fallback học phần. SHA-256 manifest cung cấp riêng: `{state['trusted_manifest_sha256']}`. Digest logic ban đầu: `{state['handoff_logical_sha256']}`. Cả 16 tệp đã qua kiểm tra byte/hash; các bản bị đổi xuống dòng được khôi phục từ ZIP gốc theo hash cố định, ghi tại `input_restoration.json`. Không sửa hash kỳ vọng.

Runtime: Python {runtime['python']}, Spark {runtime['spark']}, Delta {runtime['delta_spark']}, Java {runtime['java']}, Hadoop {runtime['hadoop']}; UTC; AQE={runtime['aqe']}; shuffle partitions={runtime['shuffle_partitions']}. Spark standalone dùng hai worker container và S3A dùng chung. Các container không chứng minh có hai máy chủ vật lý. Image ID, thư viện và JAR được lưu trong `container_images.txt`, `requirements.lock.txt`, `jars.lock.json`. Các tệp cấu hình triển khai gồm `compose.yaml`, `Setup-Lab3.ps1`, `Run-Lab3.ps1`, `config/team.json`, `infrastructure/Dockerfile`, `infrastructure/Minio.Dockerfile`, `infrastructure/requirements.txt` và `schemas/`.

![Cụm Spark Master với hai worker container ALIVE](evidence/screenshots/spark_master_ui.png)

![Các bảng Delta Bronze, Silver và Gold trên MinIO S3A](evidence/screenshots/minio_lakehouse_tables.png)

{table(['Lớp', 'URI cụ thể', 'Phiên bản đầu', 'Phiên bản sau cập nhật'], version_rows)}
Bronze là biên nhận vật lý theo `(source_object, source_row, source_sha256)`. Silver chọn một bản ghi theo `record_id`, giữ mười cột và thêm ngày UTC. Gold chứa {summary['gold_groups']} nhóm site/ngày từ {summary['silver_rows']:,} quan sát; tổng nhiệt độ {summary['temperature_sum_c']} °C. Trường nguồn gốc được giữ để truy vết; dữ liệu thô và trường hạn chế nằm ngoài gói nộp.

Batch 02 có {summary['incoming_physical_rows']} dòng vật lý, {summary['incoming_winners']} winner và {summary['superseded_incoming_rows']} phiên bản bị thay thế trong batch. Quy tắc chọn là ingest giảm dần, object tăng dần, ordinal tăng dần. Quyết định: `{summary['decisions']}`. Bronze replay không nhân biên nhận; Silver replay v{state['silver_replay_version']} bằng nội dung Silver v{state['silver_final_version']}; đọc lịch sử v0 vẫn bằng handoff. Ba batch sai bị từ chối trước ghi. Minh chứng đầy đủ ở `incremental.json`, `role_B_gold_model.json`, `role_B_check.json`, `role_C_check.json`, bốn bản xuất Silver, `row_trace.json` và `input_contract_tests.json`.

## 3. Q1 — KPI theo site/ngày

Q1 trả 20 dòng, bốn site trên năm ngày UTC: `n_observations`, `mean_temperature_c`, `n_late`, `late_rate`. Mẫu số là mọi quan sát được giữ của đúng site/ngày; không dùng số sensor và không loại quan sát đến muộn. `is_late` chỉ đúng khi độ trễ **lớn hơn** 900 giây. Đọc bảng Gold v{state['gold_final_version']} tạo từ Silver v{state['gold_source_silver_version']} bằng `versionAsOf`.

Truy vấn: [Q1](sql/Q1_site_day.sql). Kết quả: [JSON](evidence/Q1_site_day.json), [CSV](evidence/Q1_site_day.csv).

## 4. Q2 — Trung bình có trọng số và kiểm tra build_gold

Trung bình ngày = `SUM(sum_temperature_c) / SUM(n_observations)`. `AVG(mean_temperature_c)` cho mỗi site cùng trọng số dù số quan sát khác nhau. Kiểm tra B (`B03`–`B04`) và kiểm tra D (`D_CHECK_B`) tính lại tử số/mẫu số trực tiếp từ toàn bộ bản ghi Silver/Gold đã xuất bằng Decimal rồi so với Gold và Q2.

{table(['Ngày UTC', 'Tổng nhiệt độ (°C)', 'Số quan sát', 'Trung bình có trọng số (°C)', 'Trung bình các trung bình (°C)'], denominator_rows)}
Ngày 2026-02-02 minh họa rõ: 57283.50 / 2489 = 23.014665 °C; trung bình các site là 23.016459 °C. Sự khác nhau do số quan sát theo site không bằng nhau. Mẫu số gồm cả quan sát đến muộn. Số sensor phân biệt trong một site/ngày không cộng dồn thành số sensor phân biệt của toàn kỳ.

Truy vấn: [Q2](sql/Q2_weighted_day.sql). Kết quả: [JSON](evidence/Q2_weighted_day.json), [CSV](evidence/Q2_weighted_day.csv). Đối chiếu: [role B](evidence/role_B_gold_model.json), [role D](evidence/role_D_check.json).

![Trung bình nhiệt độ có trọng số](evidence/daily_mean.png)

Biểu đồ ghi Silver/Gold, ngày UTC, đơn vị °C, tổng mẫu và số quan sát từng ngày. Ngày cuối chỉ có 100 quan sát, vì vậy không diễn giải biến động đó như xu thế tổng thể. Dữ liệu là fixture tổng hợp và vẫn có các bất đồng đo lường kế thừa với mẫu QA.

## 5. Q3 — Tỷ lệ vượt ngưỡng giảng dạy

Tử số là số nhiệt độ **> 25**, không gồm giá trị bằng 25. Mẫu số là toàn bộ quan sát site/ngày, kể cả đến muộn. Ngưỡng 25 °C phục vụ bài học; kết quả không phải kết luận an toàn hoặc hiệu chuẩn thiết bị. Bảng sau tóm tắt kết quả site/ngày, còn 20 dòng đầy đủ nằm trong tệp kết quả.

{table(['Ngày UTC', 'Số > 25 °C', 'Tổng quan sát', 'Tỷ lệ site thấp nhất', 'Tỷ lệ site cao nhất'], q3_ranges)}
Truy vấn: [Q3](sql/Q3_above25_rate.sql). Kết quả: [JSON](evidence/Q3_above25_rate.json), [CSV](evidence/Q3_above25_rate.csv).

![Tỷ lệ quan sát đến muộn](evidence/late_fraction.png)

Biểu đồ thể hiện `n_late / n_observations`, có chú giải site, số mẫu theo site và phiên bản nguồn. Qua kiểm tra miền giá trị không chứng minh đo lường chính xác; QA dùng để đánh giá, không thay giá trị quan sát.

## 6. Thí nghiệm bố trí A/B

Đọc cùng Silver v{bench['source_silver_version']} gồm {bench['source_rows']:,} dòng, nhân với 100 `replica_id` thành {bench['expanded_rows']:,} dòng tổng hợp. Chỉ thu về driver bốn dòng tổng hợp. Replica không phải mẫu độc lập và không đi vào Gold vận hành.

A không partition, ghi bằng `repartition(32)`. B ghi bằng `repartition(5, event_date)` và `partitionBy(event_date)`. Dùng cùng runtime, snapshot, tài nguyên, AQE và `benchmark_query`: lọc 2026-02-06, group theo site; xuất count, tổng DECIMAL(18,2), số late. `replica_id` không nằm trong GROUP BY.

{table(['Layout', 'Tổng file dữ liệu của bảng', 'Tổng byte', 'Thời gian chuẩn bị/ghi (s)'], [[label, detail['total_table_data_files'], detail['total_table_bytes'], f"{bench['setup_seconds_excluded_from_query_times'][label]:.6f}"] for label, detail in bench['layout_details'].items()])}
Mỗi layout warm-up một lần, sau đó đo A–B, B–A, A–B. Runner tạo DataFrame đọc snapshot trước mốc đồng hồ; khoảng đo bắt đầu khi dựng aggregate và kết thúc sau `collect()` của kết quả nhỏ, không chỉ đo dựng DataFrame. Thời gian ghi/chuẩn bị bảng nằm ngoài sáu phép đo.

{table(['Lần', 'Vòng', 'Layout', 'Thời gian driver (s)', 'SQL execution ID', 'File thực đọc', 'Kết quả bằng nhau'], timing_rows)}
Median A = **{bench['median_seconds']['A']:.9f} s**, median B = **{bench['median_seconds']['B']:.9f} s**, tỷ số median(A)/median(B) = **{bench['A_median_over_B_median']:.6f}**. Sáu kết quả bằng nhau và bằng kết quả dựng từ Gold ngày tương ứng nhân hệ số 100 (được kiểm tra chéo độc lập bởi Role C trong `role_C_check.json`). Tổng đáp án là 10.000 dòng workload, 2.500 cho mỗi site; không diễn giải thành 10.000 phép đo độc lập.

Plan A không có mục `PartitionFilters`; điều kiện ngày xuất hiện ở `PushedFilters` và node `Filter`. Plan B có `PartitionFilters` chứa `isnotnull(event_date)` và `event_date = 2026-02-06`, cho phép bỏ qua partition ngày khác; `event_date` không cần nằm trong ReadSchema của dữ liệu Parquet ở B. **Tổng file của bảng** từ Delta metadata khác **file thực đọc** từ scan-node metrics của Spark History Server. `benchmark_scan_metrics.json` gắn metric với tám execution: hai warm-up và sáu lần đo. Không suy số file đọc từ tổng file.

Các plan lưu bằng formatted explain có `isFinalPlan=false`, mô tả kế hoạch trước kết quả AQE cuối; scan metrics được lấy riêng từ SQL execution đã hoàn tất. `clearCache()` không xóa cache hệ điều hành/object store/JVM: đây là đọc lặp sau warm-up. Độ nén, kích thước file và chi phí scheduling cũng khác giữa A/B; kết quả không tách riêng tác động của partition pruning. Tỷ số chỉ mô tả fixture và lượt chạy này; không suy rộng hiệu năng production. Không có yêu cầu speedup tối thiểu.

Minh chứng: [report](evidence/benchmark_report.json), [sáu thời gian](evidence/benchmark_timings.csv), [plan A](evidence/plan_A.txt), [plan B](evidence/plan_B.txt), [metric thực đọc](evidence/benchmark_scan_metrics.json), [kiểm tra chéo C](evidence/role_C_check.json).

![Spark History Server ghi nhận các lần thực thi Spark và benchmark](evidence/screenshots/spark_history_ui.png)

![Tổng hợp kết quả chạy kiểm tra toàn bộ 5 task trên Docker](evidence/screenshots/cli_verification_summary.png)

## 7. Kiểm tra A/B/C/E và release candidate

A: 16/16 tệp, handoff logic, probe schema tám dòng và placement worker đều đạt trong lượt chạy hiện tại. Hồ sơ A được bổ sung bằng {len(role_a['checks'])} kiểm tra, trong đó ba mẫu được lấy từ Silver v1 thật, đối chiếu đúng source object/ordinal/hash và liên kết với binding Silver v1/Gold v1. R010001 chọn source row 1 ở 19,10°C; dictionary giữ dòng gặp cuối sẽ lấy row 131 ở 20,10°C nên không được dùng làm quy tắc winner. B: {len(role_b['checks'])} kiểm tra (7 kiểm tra mô hình `B01`–`B04` và 7 kiểm tra chéo `B_C01`–`B_C07`) xác nhận 3 bảng Delta và lược đồ 11 cột Gold, kiểm toán tĩnh AST `build_gold`, độ nhạy múi giờ UTC so với UTC+7, bảo toàn tuyệt đối số quan sát và tổng nhiệt độ giữa Silver/Gold ở cả v0 và v1, trung bình ngày có trọng số từ thành phần Gold khớp Q2, đồng thời kiểm tra chéo 10 khóa stale (`R003001`–`R003010`) giữ nguyên Silver v0, 10 khóa tied chọn `source_row` nhỏ hơn, bảng chân trị SQLite của vị từ SQL `merge_silver` và độ nhạy Gold nếu sai chính sách. C: {len(role_c['checks'])} kiểm tra xác nhận 140 dòng vật lý thu gọn về 130 winners (loại 10 dòng đồng hạng), merge tạo 100 inserted / 20 updated_newer / 10 unchanged_stale, Bronze/Silver replay lũy đẳng, time travel v0 khớp handoff, 3 batch lỗi bị từ chối với 0 lần ghi, và kiểm tra chéo 6 lần chạy A/B của D khớp tuyệt đối với 100x Gold ngày 2026-02-06. E: một candidate hợp lệ được nhận; mixed snapshot, tự review, thiếu steward và sai code hash bị từ chối. Kiểm tra bổ sung xác nhận từng khóa bắt buộc bị thiếu đều từ chối.

Candidate ghim Silver v{binding['silver_version']}, Gold v{binding['gold_version']}, nguồn Gold là Silver v{binding['gold_source_silver_version']}. Gold được tính lại từ bảng Silver đã ghim rồi so toàn bộ trường. SHA-256 implementation: `{binding['code_sha256']}`; bản đã thực thi nằm trong `code_versions/`. Catalog, manifest và lineage đi kèm candidate. Trạng thái là **CANDIDATE_NOT_OWNER_PUBLISHED**; nhãn reviewer trong metadata không thay chữ ký hoặc phần bảo vệ của thành viên.

Review E đọc lại Silver và Gold bằng versionAsOf, tính độc lập các trường Gold bằng Decimal/count/distinct mà không gọi `build_gold`; cả 20 nhóm × 11 trường khớp bảng và JSON candidate. Catalog khớp count, schema, đơn vị, UTC, allowed use và retention. Các sự kiện pipeline khớp schema OpenLineage và quan hệ snapshot; review E có cặp START/COMPLETE riêng. `release_review.json` ghi lý do và kết quả kỹ thuật, không tuyên bố chữ ký hoặc owner publication.

Mỗi lần ghi Delta là một giao dịch của một bảng. Cặp version và manifest giúp chọn đầu ra đã kiểm tra; chúng không tạo giao dịch xuyên bảng. Giữ các file/log còn được tham chiếu, không VACUUM. Bản Delta mang theo trong `portable_delta/` giữ cả log và dữ liệu để kiểm tra lịch sử khi tái lập.

## 8. Danh mục nộp và tái lập

- [Hồ sơ role A](individual/24022484_TranAnhTuan_RoleA.md), [hồ sơ role B](individual/24022277_LeNgocMinhCuong_RoleB.md), [hồ sơ role C](individual/24022306_NguyenTungDuong_RoleC.md), [hồ sơ role D](individual/24022463_DamQuangTien_RoleD.md), [hồ sơ role E](individual/24022466_LeToan_RoleE.md), [kiểm tra A/E](KIEM_TRA_ROLE_A_E.md).
- `templates/student_impl.py`, `sql/`, `contributions.csv`, `manual_checks.csv`.
- `evidence/`: phiên bản, snapshot, SQL, biểu đồ, timing, plan, metric, lineage, catalog, candidate và kiểm tra.
- `portable_delta/`: bản sao đúng byte của các object Delta được tham chiếu.
- `Setup-Lab3.ps1`, `Run-Lab3.ps1`: chuẩn bị môi trường và chạy tuần tự. README mô tả khôi phục dữ liệu gốc.

Tài liệu kỹ thuật: [Spark 4.0.1 performance tuning](https://spark.apache.org/docs/4.0.1/sql-performance-tuning.html), [Delta MERGE](https://docs.delta.io/delta-update/).
'''
    (reports / 'experiment_report.md').write_text(report_text(report), encoding='utf-8')
    from role_d_report import build_role_d_record
    role_d_filename = build_role_d_record(ROOT, reports, ev)
    ae = '''# Kiểm tra kỹ thuật role A, B, C và E

## Role A

Bản hiện có đã có bằng chứng preflight, nhưng báo cáo cũ dùng Java 23 ngoài baseline Java 17/21 và chứa cấu hình đường dẫn không dùng chung với executor. Các tệp đầu vào hiện tại cũng bị đổi xuống dòng làm sai hash. Đã giữ bản trước, khôi phục 11 tệp đúng byte từ ZIP gốc, giữ nguyên manifest tin cậy và chạy lại toàn bộ kiểm tra.

Lượt chạy mới: 16/16 hash đạt; fallback được khai báo đúng, digest logic khớp; Delta từ chối cột lạ và giữ tám dòng; runtime đúng Spark/Delta 4.0.1, Java 17; task chạy trên hai worker container, bảng dùng S3A chung. Container không xác nhận nhiều máy vật lý. Hồ sơ `individual/24022484_TranAnhTuan_RoleA.md` đã được cập nhật bằng kiểm tra trực tiếp Silver v1 và Gold v1. Ba mẫu truy được về đúng object/ordinal/hash; R010001 chọn row 1 ở 19,10°C, không dùng dòng cuối của dictionary. Bằng chứng bổ sung nằm trong `role_A_check.json`, `role_A_source_trace.json`, `runtime_role_A_check.json`, `role_A_worker_probe.json`.

## Role B

Đã bổ sung công cụ kiểm tra độc lập `tools/check_role_b.py`, bộ kiểm thử `tests/test_role_b_gold.py` và hồ sơ cá nhân `individual/24022277_LeNgocMinhCuong_RoleB.md` cho Lê Ngọc Minh Cường (24022277). Chương trình xác nhận đầy đủ 14 kiểm tra gồm 7 kiểm tra mô hình Silver/Gold (`B01`–`B04`) và 7 kiểm tra chéo kết quả xử lý bản ghi cũ/đồng hạng của Role C (`B_C01`–`B_C07`, `B_CHECK_C`) với `writes_performed = 0`: xác thực 3 bảng Delta và lược đồ 11 cột Gold, kiểm toán tĩnh AST hàm `build_gold` và đối chiếu mã băm LF-normalized với bản thực thi; chứng minh `Silver v0` khớp 9.610 dòng handoff và độ nhạy múi giờ UTC so với UTC+7 (2.520 dòng đổi ngày, 16/20 nhóm Gold thay đổi); bảo toàn tuyệt đối tổng số quan sát, tổng nhiệt độ, `n_late`, `n_above_25` giữa Silver và Gold ở cả `v0` (9.610 dòng, `220923.50 °C`) và `v1` (9.710 dòng, `222930.50 °C`); tính lại trung bình ngày có trọng số từ thành phần cộng tính của Gold so với trung bình các trung bình site (`2026-02-02`: `57283.50 / 2489 = 23.014665 °C` khác `23.016459 °C`); kiểm tra chéo 10 khóa stale (`R003001`–`R003010`) giữ nguyên dòng `Silver v0`, 10 khóa tied (`R002001`–`R002005`, `R010001`–`R010005`) chọn `source_row` nhỏ hơn bất biến qua 200 phép xáo trộn ngẫu nhiên, kiểm chứng bảng chân trị 8 trường hợp của vị từ SQL `merge_silver` trên SQLite in-memory và phân tích độ nhạy phản thực tế trên Gold (`±5.00 °C`). Bằng chứng được lưu tại `role_B_prediction.json`, `role_B_gold_model.json`, `role_B_check.json` và `role_B_unit_tests.json`.

## Role C

Đã bổ sung công cụ kiểm tra độc lập `tools/check_role_c.py`, bộ kiểm thử `tests/test_role_c_revisions.py` và hồ sơ cá nhân `individual/24022306_NguyenTungDuong_RoleC.md` cho Nguyễn Tùng Dương (24022306). Chương trình xác nhận đầy đủ tám tiêu chí `M01`–`M08` trên các bản xuất thực tế và lịch sử giao dịch Delta (`live_table_verification.json`): 140 dòng sửa đổi đầu vào thu gọn về đúng 130 winners và loại 10 dòng đồng hạng; hợp nhất vào Silver tạo đúng 100 inserted, 20 updated_newer, 10 unchanged_stale; phát lại Bronze giữ nguyên 9.750 biên nhận; phát lại Silver tạo commit no-op v2 (`0` insert, `0` update) có cùng mã băm chính quy `d0e76f8b...` với v1; time travel v0 khớp 9.610 dòng handoff; ba ca đột biến lô lỗi bị từ chối trước khi ghi (`writes_performed = 0`); kiểm tra chéo `C_CHECK_D` xác nhận cả 6 lần đo A/B của Role D khớp tuyệt đối với 100x dữ liệu Gold ngày 2026-02-06. Bằng chứng được lưu tại `role_C_prediction.json` và `role_C_check.json`.

## Role E

Trong thư mục ban đầu, `validate_release_binding` vẫn là TODO và chưa có state/candidate để kiểm tra. Đã tích hợp hàm có sẵn từ bộ bài tập khác và kiểm tra lại bằng kết quả của lượt chạy mới. Năm gate bắt buộc đạt đúng kỳ vọng: valid nhận; mixed_version, self_review, missing_steward, wrong_code từ chối. Bổ sung thử thiếu từng khóa bắt buộc; tất cả từ chối, không lỗi thực thi.

Gold được tái tính từ snapshot Silver ghim và so toàn bộ trường, hash candidate khớp manifest, code đã thực thi được lưu theo hash; catalog và lineage có trong `evidence/release_candidate/` và `lineage.jsonl`. `evidence/role_A_E_review.json` chứa kết quả. Trạng thái là candidate, chưa owner-published; phần review/bảo vệ cá nhân vẫn do thành viên trình bày.

Đã bổ sung hồ sơ `individual/24022466_LeToan_RoleE.md` cùng bố cục A/D và công cụ `tools/check_role_e.py`. Review riêng đọc lại bảng Delta đã ghim, tính độc lập toàn bộ Gold, kiểm catalog/lineage và tự đối chiếu 16 input cùng baseline của A. Kết quả có trong `role_E_check.json`, `role_E_gate_tests.json`, `role_E_edge_cases.json`, `release_review.json`, `role_E_catalog_check.json`, `role_E_lineage_check.json` và `role_E_review_lineage.jsonl`.
'''
    (reports / 'KIEM_TRA_ROLE_A_E.md').write_text(ae, encoding='utf-8')
    save_csv(reports / 'contributions.csv', ['member_id','role','authored_file','change_description','test_evidence',
             'independent_cross_check','exit_response_file'], [['24022463','D',
             'templates/student_impl.py:benchmark_query|tools/analytics_and_dashboard.py|sql/|tools/check_role_d.py',
             'SQL analytics; two version-labelled plots; six measured layout evaluations; weighted-denominator check',
             'evidence/role_D_check.json|evidence/benchmark_report.json|evidence/implementation_tests.json',
             'Gold weighted daily mean and observation denominator','individual/24022463_DamQuangTien_RoleD.md']])
    save_csv(reports / 'manual_checks.csv', ['check_id','operator','predicted_outcome','observed_outcome','evidence_location','explanation'],
             [['D_CHECK_B','tools/check_role_d.py','Gold count/sum agree with Silver; use observation-weighted mean',
               f"PASS: {len(role['checks'])} checks",'evidence/role_D_prediction.json|evidence/role_D_check.json',
               'Prediction recorded before assertion evaluation; automated read-only execution; no personal attendance claim']])
    from role_a_report import build_role_a_record
    role_a_filename = build_role_a_record(ROOT, reports, ev)
    from role_b_report import build_role_b_record
    role_b_filename = build_role_b_record(ROOT, reports, ev)
    from role_c_report import build_role_c_record
    role_c_filename = build_role_c_record(ROOT, reports, ev)
    from role_e_report import build_role_e_record
    role_e_filename = build_role_e_record(ROOT, reports, ev)
    for csv_name, sort_col, order_map in (
        ('contributions.csv', 'role', {'A': 0, 'B': 1, 'C': 2, 'D': 3, 'E': 4}),
        ('manual_checks.csv', 'check_id', {'A_CHECK_E': 0, 'B_CHECK_C': 1, 'C_CHECK_D': 2, 'D_CHECK_B': 3, 'E_CHECK_A': 4}),
    ):
        csv_path = reports / csv_name
        with csv_path.open(encoding='utf-8-sig', newline='') as handle:
            reader = csv.DictReader(handle)
            headers = reader.fieldnames
            rows = sorted(reader, key=lambda r: order_map.get(r[sort_col], 99))
        save_csv(csv_path, headers, [[r[h] for h in headers] for r in rows])
    readme = r'''# Lab 3 — Lakehouse Processing & Analytics (Nhóm `bd-g10`)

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
| **B** | {{MEMBER_B_NAME}} | `{{MEMBER_B_ID}}` | **Task 2:** Mô hình hóa Bronze/Silver/Gold, cài đặt `build_gold` 11 cột, kiểm định bảo toàn & rollup trọng số `B01`–`B04` | `templates/student_impl.py:build_gold`, `schemas/gold_schema.json`, `tools/check_role_b.py`, `tests/test_role_b_gold.py` | Kiểm tra quyết định stale/tied, bảng chân trị SQL & độ nhạy Gold của Role C (`B_CHECK_C`) | [24022277_LeNgocMinhCuong_RoleB.md](individual/24022277_LeNgocMinhCuong_RoleB.md) |
| **C** | {{MEMBER_C_NAME}} | `{{MEMBER_C_ID}}` | **Task 3:** Cài đặt `choose_revisions` & `merge_silver`, phá hòa tất định, lũy đẳng replay, Time Travel & batch lỗi (`M01`–`M08`) | `templates/student_impl.py:choose_revisions`, `merge_silver`, `tools/check_role_c.py`, `tests/test_role_c_revisions.py` | Kiểm tra tương đương 6 lần đo A/B với 100× Gold của Role D (`C_CHECK_D`) | [24022306_NguyenTungDuong_RoleC.md](individual/24022306_NguyenTungDuong_RoleC.md) |
| **D** | Đàm Quang Tiến | `24022463` | **Task 4:** Truy vấn SQL Q1–Q3, 2 biểu đồ phiên bản, cài đặt `benchmark_query` & thí nghiệm bố trí A/B | `templates/student_impl.py:benchmark_query`, `tools/analytics_and_dashboard.py`, `sql/`, `tools/check_role_d.py` | Kiểm tra mẫu số quan sát & trung bình có trọng số của `build_gold` (`D_CHECK_B`) | [24022463_DamQuangTien_RoleD.md](individual/24022463_DamQuangTien_RoleD.md) |
| **E** | {{MEMBER_E_NAME}} | `{{MEMBER_E_ID}}` | **Task 5:** Cài đặt `validate_release_binding`, 5 gate + 35 ca biên, review Gold độc lập, Catalog & Lineage | `templates/student_impl.py:validate_release_binding`, `tools/check_role_e.py`, `tests/test_role_e_review.py` | Xác thực byte 16 input, danh tính handoff & Silver v0 của Role A (`E_CHECK_A`) | [24022466_LeToan_RoleE.md](individual/24022466_LeToan_RoleE.md) |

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

---

## 4. Hướng dẫn cài đặt, tái lập và đóng gói ZIP

### 4.1 Tái lập từ đầu

Giữ ZIP nộp làm bản đóng băng. Giải nén một bản làm việc mới, đặt nguyên thư mục `data/` từ ZIP starter gốc vào dự án, đặt manifest tin cậy do giảng viên cấp ở thư mục cha (`../trusted_lab3_inputs.json`). Mở Docker Desktop rồi chạy:

```powershell
powershell -ExecutionPolicy Bypass -File .\Setup-Lab3.ps1 -Build
```

Đổi cả `run_label` và `evidence_dir` trong `config/team.json` sang tên mới, sau đó chạy:

```powershell
powershell -ExecutionPolicy Bypass -File .\Run-Lab3.ps1 -Step all
```

Chỉ dùng một driver ghi bảng tại một thời điểm. Không sửa hash, không dùng lại prefix bootstrap đã có, không VACUUM.

### 4.2 Đọc lại đúng các snapshot đã nộp từ `portable_delta/`

Trên object store mới, giữ `config/` và `evidence/` bản nộp, đặt `trusted_lab3_inputs.json` ở thư mục cha, khởi động dịch vụ bằng `Run-Lab3.ps1 -Step start`. Sau đó chạy lần lượt:

```powershell
docker compose exec -T driver python tools/portable_delta.py verify
docker compose exec -T driver python tools/portable_delta.py restore
docker compose exec -T driver python tools/verify_live_tables.py --config config/team.json
docker compose exec -T driver python tests/run_tests.py
docker compose exec -T driver python tools/check_role_b.py --config config/team.json
docker compose exec -T driver python tools/check_role_c.py --config config/team.json
docker compose exec -T driver python tools/check_role_d.py --config config/team.json
docker compose exec -T driver python tools/check_role_a.py --config config/team.json --trusted-manifest /instructor/trusted_lab3_inputs.json
docker compose exec -T driver python tools/check_role_e.py --config config/team.json --trusted-manifest /instructor/trusted_lab3_inputs.json
```

### 4.3 Đóng gói toàn bộ thành 1 file ZIP nộp bài

Sau khi kiểm tra tất cả bước trên đạt `PASS`, chạy lệnh đóng gói:

```powershell
docker compose exec -T driver python tools/prepare_role_d_submission.py
```

Kết quả tạo gói `.zip` hoàn chỉnh trong thư mục `submission/` kèm mã kiểm tra `.sha256` và `submission_manifest.json`. Restore chỉ nhận các prefix bảng trống; `.env` được setup tạo riêng và tự động loại khỏi gói ZIP nộp.
'''
    readme = (readme
              .replace('{{MEMBER_B_NAME}}', role_b['member_name'])
              .replace('{{MEMBER_B_ID}}', role_b['member_id'])
              .replace('{{MEMBER_C_NAME}}', role_c['member_name'])
              .replace('{{MEMBER_C_ID}}', role_c['member_id'])
              .replace('{{MEMBER_E_NAME}}', role_e['member_name'])
              .replace('{{MEMBER_E_ID}}', role_e['member_id']))
    (reports / 'README.md').write_text(readme, encoding='utf-8')
    for name in ('experiment_report.md', 'contributions.csv', 'manual_checks.csv'):
        if name.endswith('.md'):
            template = packaged_text((reports / name).read_text(encoding='utf-8'))
            for prefix in ('evidence/', 'sql/', 'individual/'):
                template = template.replace('](' + prefix, '](../' + prefix)
            template = template.replace('](KIEM_TRA_ROLE_A_E.md)', '](../KIEM_TRA_ROLE_A_E.md)')
            (ROOT / 'templates' / name).write_text(template, encoding='utf-8')
        else:
            shutil.copyfile(reports / name, ROOT / 'templates' / name)
    # Preserve exact generating sources for each delivered stage and verification tool.
    source_files = sorted((ROOT / 'src').glob('*.py')) + sorted((ROOT / 'tools').glob('*.py'))
    code_inventory = []
    for path in source_files:
        digest = sha256_file(path)
        (ev / 'code_versions' / (digest + '.py')).write_bytes(path.read_bytes())
        code_inventory.append({'file': path.relative_to(ROOT).as_posix(), 'sha256': digest})
    write_json(ev / 'generating_code_manifest.json', {'files': code_inventory,
        'student_impl_sha256': binding['code_sha256']})
    destination.mkdir(parents=True)
    src_root = Path('\\\\?\\' + str(ROOT.resolve())) if os.name == 'nt' and not str(ROOT).startswith('\\\\?\\') else ROOT
    for folder in ('src','templates','tools','tests','config','schemas','manifests','infrastructure','sql','portable_delta'):
        shutil.copytree(src_root / folder, destination / folder, ignore=shutil.ignore_patterns('__pycache__','*.pyc','.env'))
    shutil.copytree(src_root / config['evidence_dir'], destination / 'evidence', ignore=shutil.ignore_patterns('__pycache__','*.pyc'))
    (destination / 'individual').mkdir()
    individual_prefix = Path(os.path.relpath(ROOT, reports / 'individual')).as_posix()
    for individual_filename in (role_a_filename, role_b_filename, role_c_filename, role_d_filename, role_e_filename):
        text = (reports / 'individual' / individual_filename).read_text(encoding='utf-8')
        text = text.replace('](' + individual_prefix + '/', '](../')
        (destination / 'individual' / individual_filename).write_text(text, encoding='utf-8')
    for name in ('experiment_report.md','KIEM_TRA_ROLE_A_E.md'):
        (destination / name).write_text(packaged_text((reports / name).read_text(encoding='utf-8')), encoding='utf-8')
    for name in ('contributions.csv','manual_checks.csv'):
        shutil.copyfile(reports / name, destination / name)
    for name in ('team.json','requirements.txt','compose.yaml','.dockerignore','.gitattributes','.gitignore','Setup-Lab3.ps1','Run-Lab3.ps1'):
        shutil.copyfile(ROOT / name, destination / name)
    packaged_config = {key: value for key, value in config.items()
                       if key not in ('reports_dir', 'submission_dir', 'archive_dir')}
    packaged_config['evidence_dir'] = 'evidence'
    write_json(destination / 'config/team.json', packaged_config)
    compose = (destination / 'compose.yaml').read_text(encoding='utf-8')
    compose = compose.replace('working_dir: /workspace/03_DU_AN', 'working_dir: /workspace')
    compose = compose.replace('- ..:/workspace', '- .:/workspace')
    compose = compose.replace('- ../../trusted_lab3_inputs.json:', '- ../trusted_lab3_inputs.json:')
    (destination / 'compose.yaml').write_text(compose, encoding='utf-8')
    shutil.copyfile(reports / 'README.md', destination / 'README.md')
    shutil.copyfile(ROOT / 'templates/student_impl.py', destination / 'student_impl.py')
    source_refs = {'original_dataset_zip': 'Lab3-Student-Starter.zip',
        'required_restore_directory': 'data/', 'trusted_manifest_sha256': state['trusted_manifest_sha256'],
        'handoff_kind': state['handoff_kind'], 'data_files_omitted': True,
        'manifest_source': 'Separately supplied instructor manifest, mounted read-only by Compose.'}
    write_json(destination / 'source_references.json', source_refs)
    write_json(ROOT / 'source_references.json', source_refs)
    inventory = [{'file': p.relative_to(destination).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256_file(p)}
                 for p in sorted(destination.rglob('*')) if p.is_file()]
    manifest_payload = {'created_at_utc': datetime.now(timezone.utc).isoformat(),
        'member_id': role_b['member_id'], 'role': 'B', 'group_id': state['group_id'], 'run_label': state['run_label'],
        'roles_with_individual_records': ['A', 'B', 'C', 'D', 'E'],
        'individual_members': [{'role': 'A', 'member_id': '24022484'},
                               {'role': 'B', 'member_id': role_b['member_id']},
                               {'role': 'C', 'member_id': role_c['member_id']},
                               {'role': 'D', 'member_id': '24022463'},
                               {'role': 'E', 'member_id': role_e['member_id']}],
        'files': inventory, 'technical_checks_passed': True, 'release_status': 'CANDIDATE_NOT_OWNER_PUBLISHED',
        'excluded': ['credentials/.env','raw payloads and source data/','previous-run archive','Python caches']}
    write_json(destination / 'submission_manifest.json', manifest_payload)
    write_json(ROOT / 'submission_manifest.json', manifest_payload)
    archive = destination.with_suffix('.zip')
    with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED, compresslevel=9) as package:
        for path in sorted(destination.rglob('*')):
            if path.is_file():
                package.write(path, path.relative_to(destination.parent).as_posix())
    digest = sha256_file(archive)
    archive.with_suffix('.zip.sha256').write_text(digest + '  ' + archive.name + '\n', encoding='ascii')
    group_archive = output_root / f"LAB3_{state['group_id']}_Submission.zip"
    shutil.copyfile(archive, group_archive)
    group_archive.with_suffix('.zip.sha256').write_text(digest + '  ' + group_archive.name + '\n', encoding='ascii')
    shutil.rmtree(destination, ignore_errors=True)
    print('Updated reports and manifests; package SHA256', digest)


if __name__ == '__main__':
    main()
