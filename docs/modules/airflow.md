# Airflow (TV3) — `airflow/dags/credit_card_daily.py`

Đề bài yêu cầu dùng Airflow lên lịch quá trình đọc dữ liệu và hiển thị trên Power BI sao cho dữ liệu được cập nhật mỗi ngày.
Dự án dùng **một DAG** `credit_card_daily_analytics`, chạy trên **Airflow 3.4 cài trong WSL** theo lab.
DAG vẫn tương thích Airflow 2.x (bản Docker dự phòng trong `docker-compose.yml`).

## DAG

Lịch `@daily` lúc 00:00 giờ Việt Nam (`Asia/Ho_Chi_Minh`), `catchup=False`, `max_active_runs=1`. Mỗi task thử lại 2 lần, cách nhau 5 phút
(đổi bằng biến `CC_DAG_RETRIES`), riêng `refresh_powerbi` không thử lại.

```
check_inputs -> aggregate_and_export -> verify_exports -> mark_powerbi_refresh -> refresh_powerbi
```

| Task | Việc làm | Lỗi khi |
|---|---|---|
| `check_inputs` | Kiểm tra HDFS đã có `processed/valid/*.csv` do Spark Streaming ghi | Chưa đặt `HDFS_USER`, HDFS không truy cập được, chưa có dữ liệu |
| `aggregate_and_export` | `src.analytics.aggregate.run(publish=True)`: đọc valid/fraud/rejected, khử trùng theo `txn_id`, tính 8 bảng thống kê + 3 bảng giao dịch/KPI, ghi 11 CSV vào `data/exports/` và HDFS `/credit_card_analytics/exports/` | Đọc/ghi HDFS lỗi |
| `verify_exports` | Mọi bảng tổng hợp phải cộng lại đúng tổng của tập giao dịch hợp lệ (`reconciliation.all_ok`) | Số liệu lệch |
| `mark_powerbi_refresh` | Ghi `exports/_LAST_REFRESH.json`: `run_id`, thời điểm chạy, KPI | Ghi HDFS lỗi |
| `refresh_powerbi` | Gọi API refresh semantic model trên Power BI Service (`src/analytics/powerbi_refresh.py`) và chờ trạng thái `Completed` | Power BI Service báo lỗi. Thiếu biến `POWERBI_*` thì task **skipped**, không lỗi |

### Vì sao chạy lại không bị đếm trùng

Mỗi lần chạy, DAG tính lại từ **toàn bộ** `processed/valid` (không cộng dồn vào kết quả cũ), bỏ giao dịch trùng `txn_id`,
loại mọi giao dịch fraud lọt vào tập hợp lệ, rồi **ghi đè** 11 file CSV. Vì vậy chạy nhiều lần trong một ngày cho cùng một kết quả.

### Thay đổi khi chuyển sang Airflow 3

- Import `DAG` từ `airflow.sdk`, `PythonOperator` từ provider `standard`, có fallback cho Airflow 2.
- Trigger tay trên Airflow 3 **không có `logical_date`**, nên biến `ds` không tồn tại. Task `mark_powerbi_refresh` dùng `run_id`
  và `dag_run.run_after` thay cho `ds`.
- DAG refresh Power BI tách riêng trước đây (`powerbi/credit_card_powerbi_daily.py`) chờ đúng logical date bằng `ExternalTaskSensor`.
  Cơ chế này không dùng được với lần trigger tay trên Airflow 3, nên phần refresh được gộp thành task cuối của DAG này.
- File DAG được symlink vào `~/airflow/dags`; DAG tìm thư mục repo bằng `os.path.realpath(__file__)` hoặc biến `PROJECT_ROOT`.

## Chạy

Xem [các bước cài và chạy Airflow trong WSL](../setup.md#6-airflow-trong-wsl-tổng-hợp-và-xuất-csv-mỗi-ngày), gồm cách trigger hai lần để so sánh kết quả.

| Script | Việc làm |
|---|---|
| `scripts/airflow_wsl/env.sh` | Kích hoạt `~/airflow_env`, đặt `PROJECT_ROOT`, `STORAGE_BACKEND=hdfs`, `WEBHDFS_URL`, `HDFS_USER` (lấy `%USERNAME%` của Windows), tắt DAG mẫu. Tự dò HDFS ở `127.0.0.1` (WSL mạng mirrored) hoặc IP gateway (WSL mạng NAT) |
| `scripts/airflow_wsl/setup_airflow.sh` | Cài `pandas`, `pyyaml`, `requests` vào venv Airflow (bằng `uv` nếu có, không thì `pip`), symlink DAG, kiểm tra DAG import được |
| `scripts/airflow_wsl/start_airflow.sh` | `airflow standalone` (api-server, scheduler, dag-processor) |
| `scripts/airflow_wsl/trigger_dag.sh [n]` | Trigger n lần, chờ xong, in trạng thái task, chụp snapshot CSV; n ≥ 2 thì so sánh |
| `scripts/check_exports.py` | Snapshot (số dòng, sha256, tổng tiền từng CSV) và so sánh các snapshot |

Tài khoản đăng nhập Airflow 3 được in ra log lúc khởi động và lưu trong `~/airflow/simple_auth_manager_passwords.json.generated`.

## Kiểm thử (H05, H06) — 14/12/2026

Môi trường: Airflow 3.4.0 trong WSL Ubuntu 22.04, HDFS 3.2.4 trên Windows, dữ liệu do Kafka 4.3.1 → Spark 3.5.9 ghi từ `sample_20.csv`.
Minh chứng: `deliverables/evidence/airflow_wsl/`.

| Kịch bản | Kết quả | File |
|---|---|---|
| Trigger tay lần 1 | DAG `success`: 4 task `success`, `refresh_powerbi` `skipped` (chưa cấu hình Power BI Service) | `manual__cc_20261214T142221Z_1.json`, `task_logs/` |
| Trigger tay lần 2 cùng ngày | DAG `success`, 11 CSV giống hệt lần 1 (số dòng, sha256, tổng tiền); chỉ `kpi_summary.csv` khác cột `generated_at` | `manual__cc_20261214T142240Z_2.json`, `rerun_compare.json` |
| HDFS không truy cập được (`WIN_HOST=127.0.0.2`, retries 0) | `check_inputs` lỗi `Connection refused`, DAG `failed`, log ghi rõ URL lỗi | `fault_hdfs_unreachable.log` |
| Chạy tự động theo lịch (toàn bộ 19.936 giao dịch) | `scheduled__2026-12-14T17:00` chạy lúc 00:00:02 ngày 15/12 và `scheduled__2026-12-23T17:00` chạy lúc 00:00:01 ngày 24/12 (giờ Việt Nam), DAG `success`, `refresh_powerbi` `skipped`. Các lượt 16/12, 21/12, 22/12, 23/12 là chạy bù khi máy bật lại | `dag_runs_list.json`, `task_logs/run_id=scheduled__*` |
| HDFS chưa có dữ liệu | `check_inputs` lỗi `Không có file processed/valid`, thử lại 2 lần cách 5 phút rồi DAG `failed` | (chạy khi chuẩn bị môi trường, không lưu log) |

### Checklist Hadoop/Airflow

- [x] Đọc/ghi được file mẫu trên HDFS (`start_hdfs.ps1` → `write_read_roundtrip: true`)
- [x] Spark ghi `processed/valid|fraud|rejected` lên HDFS và đọc lại được
- [x] Thống kê COUNT/SUM theo merchant, ngày, tháng, năm khớp dữ liệu (`verify_exports`, `reconcile_exports.py`)
- [x] DAG trigger thủ công thành công, có log từng task
- [x] Chạy DAG lặp lại cùng ngày không nhân đôi kết quả
- [x] DAG báo lỗi rõ ràng khi HDFS không truy cập được hoặc chưa có dữ liệu
- [x] Scheduler tự chạy đúng 00:00 (hai đêm 15/12 và 24/12/2026; Airflow chạy trên laptop nên các ngày máy tắt chỉ được chạy bù)
- [ ] Refresh trên Power BI Service (cần workspace, gateway và service principal; xem [powerbi/README.md](../../powerbi/README.md))

## Chạy thủ công không cần Airflow

```powershell
.\.venv\Scripts\python -m src.analytics.aggregate --storage hdfs --publish
```
