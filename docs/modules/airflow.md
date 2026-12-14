# Airflow (TV3) — `airflow/dags/credit_card_daily.py`

DAG `credit_card_daily_analytics`, lịch `@daily`, `catchup=False`, retry 2 lần/5 phút:

```
check_inputs -> aggregate_and_export -> verify_exports -> mark_powerbi_refresh
```

| Task | Việc làm |
|---|---|
| check_inputs | Có file `processed/valid/*.csv` trên storage (HDFS/local) chưa |
| aggregate_and_export | `src.analytics.aggregate.run(publish=True)`: 11 bảng CSV → `data/exports/` + `<root>/exports/` |
| verify_exports | Đối soát tổng hợp phải `all_ok` |
| mark_powerbi_refresh | Ghi `exports/_LAST_REFRESH.json` (KPI + thời điểm) |

## Chạy bằng Docker (đã kiểm chứng bằng `airflow dags test`)

```powershell
$env:HDFS_USER = $env:USERNAME           # user sở hữu thư mục HDFS
docker compose --profile airflow run --rm airflow bash -c "airflow db migrate && airflow dags test credit_card_daily_analytics 2026-11-27"
# Chạy webserver + scheduler để lập lịch thật:
docker compose --profile airflow up -d airflow     # UI: http://localhost:8080 (user admin, mật khẩu in trong log container)
```

Container đọc/ghi HDFS trên máy host qua `host.docker.internal:9870` (WebHDFS) — đặt trong `docker-compose.yml`.

## Chưa kiểm chứng

- Scheduler chạy tự động qua nhiều ngày (mới chạy `airflow dags test` cho logical date 2026-11-27).
- Refresh dataset trên Power BI Service: cần on-premises gateway hoặc gọi REST API
  `POST /groups/{groupId}/datasets/{datasetId}/refreshes` với service principal — chưa triển khai, chưa có tài khoản.

## Chạy thủ công không cần Airflow

```powershell
python -m src.analytics.aggregate --storage hdfs --publish
```
Có thể đặt lệnh trên vào Windows Task Scheduler nếu nhóm không dùng Airflow.
