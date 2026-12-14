# Thiết lập môi trường

## Spark 3.5.9

Dự án dùng PySpark 3.5.9, Spark 3.5.9 bản Scala 2.12 và connector `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9`. Tạo môi trường Python riêng để cài các phiên bản trong `requirements.txt`. Kafka và HDFS có thể chạy trực tiếp trên Windows. [Tài liệu Kafka connector của Apache Spark 3.5.9](https://spark.apache.org/docs/3.5.9/structured-streaming-kafka-integration.html)

## Môi trường của lần chạy Spark 4.2.0 ngày 27/11/2026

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
python -m venv .venv\spark359
$env:Path = "$PWD\.venv\spark359\Scripts;$env:Path"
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

## Dùng Kafka và Hadoop cài trực tiếp trên Windows

Các ví dụ bên dưới dùng ổ `C:`. Nếu cài ở vị trí khác, thay đường dẫn tương ứng trong PowerShell. Với Kafka và Hadoop đã cài và khởi tạo dữ liệu, có thể bỏ qua các lệnh Docker. Mở một PowerShell cho Kafka, dùng đúng file cấu hình broker đã khởi tạo.

```powershell
& 'C:\kafka\bin\windows\kafka-server-start.bat' 'C:\kafka\config\kraft\server.properties'
```

Mở PowerShell tại gốc repository, chọn môi trường Python ở trên rồi đặt biến phù hợp với máy. Chạy script HDFS nếu NameNode hoặc DataNode chưa chạy.

```powershell
$env:SPARK_HOME = 'C:\spark-3.5.9-bin-hadoop3'
$env:SPARK_JAVA_HOME = 'C:\Java\jdk-1.8'
$env:HADOOP_HOME = 'C:\Hadoop'
$env:HADOOP_JAVA_HOME = 'C:\Java\jdk-1.8'
.\scripts\start_hdfs.ps1
```

Dùng Kafka CLI cài sẵn để tạo một topic kiểm thử mới. Chạy producer và job Spark từ ứng dụng Python của dự án.

```powershell
$run = Get-Date -Format yyyyMMddHHmmss
$topic = "credit-card-spark359-$run"
$out = "hdfs://localhost:9000/credit_card_analytics/spark359_$run"
& 'C:\kafka\bin\windows\kafka-topics.bat' --bootstrap-server localhost:9092 --create --topic $topic --partitions 1 --replication-factor 1
python -m src.ingestion.producer --sink kafka --topic $topic --max-records 25
.\scripts\run_spark_stream.ps1 --topic $topic --available-now --output-root $out --metrics-out "data/exports/spark359_$run.jsonl"
```

Kafka broker chạy ở `localhost:9092` theo cấu hình mẫu. Nếu cổng mở nhưng kết nối timeout, kiểm tra hai tham số `listeners` và `advertised.listeners`. Spark cần connector riêng trong JVM dù đã có broker cài trên máy. Job thử dùng JAR từ cache Ivy hoặc thư mục `SPARK_KAFKA_JARS_DIR` nếu đủ bộ theo `KAFKA_JAR_NAMES`, rồi dùng Maven khi không có bộ phù hợp.

## Airflow (Docker)

```powershell
$env:HDFS_USER = $env:USERNAME     # bắt buộc khi STORAGE_BACKEND=hdfs: user sở hữu thư mục HDFS
docker compose --profile airflow run --rm airflow bash -c "airflow db migrate && airflow dags test credit_card_daily_analytics 2026-11-27"
```

## Sinh lại báo cáo / slide

Xem `scripts/report/README.md` (`python scripts/build_report_assets.py`, rồi `node build_report.js` / `node build_slides.js`).

## Kiểm thử

```powershell
python -c "import pyspark; print(pyspark.__version__, pyspark.__file__)"
python -m pytest tests/integration/test_spark_parity.py -q -ra
python -m pytest tests -q -ra       # bài Kafka/WebHDFS tự bỏ qua nếu dịch vụ chưa chạy
```

## Lỗi đã gặp và cách xử lý

| Hiện tượng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `Python worker failed to connect back` / "Python was not found" | Spark gọi alias `python` của Windows Store | Đặt `PYSPARK_PYTHON` = đường dẫn python thật (đã làm trong `env.ps1`, conftest, job) |
| `CAST_INVALID_INPUT` khi có dữ liệu lỗi | Phép ép kiểu nhận chuỗi sai khi ANSI bật | Dùng `try_cast` trong Spark SQL và kiểm tra định dạng tiền trước khi đổi kiểu |
| Thiếu `distutils` khi gọi `toPandas()` | Đường chuyển đổi của PySpark 3.5.9 dùng mô-đun này, còn Python 3.12 đã bỏ nó | Job lấy các dòng đã tổng hợp bằng `collect()` rồi dùng pandas để xuất bản CSV local |
| WebHDFS rất chậm (~21 giây/lần đọc) | Redirect DataNode dùng hostname `MAY.mshome.net`, phân giải DNS chậm | `storage.webhdfs_datanode_host: 127.0.0.1` |
| Mỗi request WebHDFS chậm ~2 giây | `localhost` → Python thử IPv6 `::1` trước | Dùng `127.0.0.1` trong `webhdfs_url` |
| `Failed to delete ... spark-*\userFiles...` khi tắt Spark | Windows khóa file jar tạm | Vô hại, có thể xóa thư mục tạm thủ công |
| Ký tự tiếng Việt lỗi trong script `.ps1` | PowerShell 5.1 đọc file không BOM theo ANSI | Lưu `.ps1` dạng UTF-8 có BOM |
