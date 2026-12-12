# Thiết lập môi trường

## Phiên bản đã kiểm chứng trên máy dev (27/11/2026)

| Thành phần | Phiên bản | Trạng thái |
|---|---|---|
| OS | Windows 11 Home 10.0.26200 | đã chạy |
| Python | 3.10.1 | đã chạy |
| Java cho Spark | Temurin OpenJDK 17.0.20.1 | đã chạy |
| Java cho Hadoop | JDK 8 (`C:\Java\jdk8`) | đã chạy |
| Kafka | `apache/kafka:3.9.1` (Docker, KRaft 1 node) | đã chạy |
| Spark / PySpark | 4.2.0, connector `spark-sql-kafka-0-10_2.13:4.2.0` (tải từ Maven khi chạy lần đầu) | đã chạy (local[2]) |
| Hadoop | 3.2.4 (`C:\Hadoop`, NameNode 9000, WebHDFS 9870, single node) | đã chạy |
| Airflow | `apache/airflow:2.10.5-python3.10` (Docker, standalone) | xem docs/modules/airflow.md |
| Docker | Docker Desktop, engine 29.6.1 | đã chạy |
| Power BI Desktop | Project PBIP | Đã kiểm chứng đọc CSV qua WebHDFS và đối soát trên Desktop. [Hướng dẫn sử dụng](modules/powerbi-user-guide.md) |

Máy của từng thành viên có thể khác; chỉnh đường dẫn trong `scripts/env.ps1` và `.env`.

## Cài đặt

```powershell
python -m pip install -r requirements.txt
Copy-Item .env.example .env          # chỉnh nếu cần; không commit .env
# Tải dataset (xem data/DATASET_SOURCE.md để kiểm tra SHA-256)
curl.exe -L -o data/raw/User0_credit_card_transactions.csv "https://drive.google.com/uc?export=download&id=1H568_bffz3xeoKr91ubaQEl6cbhJ7xxQ"
```

## Chạy nhanh chế độ LOCAL (không cần Kafka/Spark/HDFS)

```powershell
$env:PYTHONIOENCODING='utf-8'
python scripts/run_local_pipeline.py                                   # toàn bộ dataset, phát lại không nghỉ
python scripts/run_local_pipeline.py --min-interval 1 --max-interval 5 --max-records 10   # đúng nhịp 1–5 giây
```
Kết quả: `data/lake/run_<id>/processed/...`, CSV Power BI ở `data/exports/`, số liệu ở `deliverables/evidence/local_run_<id>.json`.

## Chạy đầy đủ Kafka → Spark → HDFS → Analytics

```powershell
powershell -ExecutionPolicy Bypass -File scripts\start_hdfs.ps1      # khởi động HDFS (không format) + tạo thư mục
powershell -ExecutionPolicy Bypass -File scripts\start_kafka.ps1     # Docker Kafka + tạo topic

# Cửa sổ 1: Spark Structured Streaming chạy liên tục
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --trigger-sec 10
# Cửa sổ 2: producer 1–5 giây/giao dịch
python -m src.ingestion.producer --sink kafka

# Hoặc phát lại nhanh toàn bộ file rồi xử lý một lần:
python -m src.ingestion.producer --sink kafka --min-interval 0 --max-interval 0
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --available-now

# Tổng hợp + xuất CSV (đọc HDFS qua WebHDFS, đẩy kết quả lên /credit_card_analytics/exports)
python -m src.analytics.aggregate --storage hdfs --publish
powershell -ExecutionPolicy Bypass -File scripts\run_spark_analytics.ps1   # bản PySpark
python scripts/reconcile_exports.py                                        # đối soát hai bản + CSV gốc
```

## Airflow (Docker)

```powershell
$env:HDFS_USER = $env:USERNAME     # bắt buộc khi STORAGE_BACKEND=hdfs: user sở hữu thư mục HDFS
docker compose --profile airflow run --rm airflow bash -c "airflow db migrate && airflow dags test credit_card_daily_analytics 2026-11-27"
```

## Sinh lại báo cáo / slide

Xem `scripts/report/README.md` (`python scripts/build_report_assets.py`, rồi `node build_report.js` / `node build_slides.js`).

## Kiểm thử

```powershell
$env:SPARK_JAVA_HOME='C:\Program Files\Eclipse Adoptium\jdk-17.0.20.101-hotspot'; $env:HADOOP_HOME='C:\Hadoop'
python -m pytest tests -q          # test tích hợp tự SKIP nếu Kafka/HDFS không chạy; SKIP_SPARK=1 để bỏ test Spark
```

## Lỗi đã gặp và cách xử lý

| Hiện tượng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `Python worker failed to connect back` / "Python was not found" | Spark gọi alias `python` của Windows Store | Đặt `PYSPARK_PYTHON` = đường dẫn python thật (đã làm trong `env.ps1`, conftest, job) |
| `CAST_INVALID_INPUT` khi có dữ liệu lỗi | Spark 4 bật ANSI mode | Dùng `try_cast` trong `normalize_df` |
| WebHDFS rất chậm (~21 giây/lần đọc) | Redirect DataNode dùng hostname `MAY.mshome.net`, phân giải DNS chậm | `storage.webhdfs_datanode_host: 127.0.0.1` |
| Mỗi request WebHDFS chậm ~2 giây | `localhost` → Python thử IPv6 `::1` trước | Dùng `127.0.0.1` trong `webhdfs_url` |
| `Failed to delete ... spark-*\userFiles...` khi tắt Spark | Windows khóa file jar tạm | Vô hại, có thể xóa thư mục tạm thủ công |
| Ký tự tiếng Việt lỗi trong script `.ps1` | PowerShell 5.1 đọc file không BOM theo ANSI | Lưu `.ps1` dạng UTF-8 có BOM |
