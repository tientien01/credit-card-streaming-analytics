# Cài đặt và chạy dự án (Windows + WSL)

Làm đúng thứ tự từ bước 1 đến bước 8. Mỗi bước có dòng **Kiểm tra** để biết đã đúng chưa trước khi sang bước sau.
Toàn bộ luồng đã chạy thật ngày 14/12/2026 trên Windows 11 với các phiên bản ở bảng dưới
(minh chứng: `deliverables/evidence/e2e_20261214/`, `deliverables/evidence/airflow_wsl/`).

## 0. Cần cài sẵn (theo các bài lab)

| Thành phần | Phiên bản đã kiểm chứng | Ghi chú |
|---|---|---|
| Python (Windows) | 3.10 và 3.11 | PySpark 3.5.9 chưa hỗ trợ chính thức 3.12 trở lên |
| JDK cho Spark và Kafka | Temurin 17 (`JAVA_HOME`) | Kafka 4.x bắt buộc JDK 17+ |
| JDK cho Hadoop | Temurin 8 | `env.ps1` tự tìm JDK 8 ở `C:\Java\jdk8`, `C:\Java\jdk-1.8*`, `C:\Program Files\Eclipse Adoptium\jdk-8*`, `C:\Program Files\Java\jdk1.8*` |
| Kafka | 4.3.1 (`C:\Kafka\kafka_2.13-4.3.1`) | Kafka 3.x KRaft cũng chạy được. Tự tìm ở `C:\Kafka\kafka_*`, `C:\kafka\kafka_*`, `C:\kafka_*` |
| Hadoop | 3.2.4 (`C:\hadoop\hadoop-3.2.4`) có `winutils.exe`, `hadoop.dll` | NameNode `hdfs://localhost:9000`, WebHDFS `9870`. Tự tìm ở `C:\Hadoop`, `C:\hadoop\hadoop-*` |
| Spark | PySpark 3.5.9 cài bằng pip | Không cần cài Spark riêng. Lần chạy đầu tải connector Kafka từ Maven (cần Internet) |
| WSL2 + Ubuntu 22.04 | Airflow 3.4.0 trong venv `~/airflow_env`, thư mục `~/airflow` | Cài theo lab Airflow |
| Power BI Desktop | Project PBIP | Xem [powerbi/README.md](../powerbi/README.md) |

Đường dẫn khác các giá trị trên thì đặt biến trước khi chạy script: `$env:KAFKA_HOME`, `$env:HADOOP_HOME`,
`$env:HADOOP_JAVA_HOME`, `$env:SPARK_JAVA_HOME`, `$env:KAFKA_JAVA_HOME`. Trong WSL: `AIRFLOW_VENV`, `AIRFLOW_HOME`.

## 1. Lấy code, tạo môi trường Python, tải dữ liệu (PowerShell tại thư mục gốc repo)

```powershell
git clone https://github.com/tientien01/credit-card-streaming-analytics.git
cd credit-card-streaming-analytics
py -3.11 -m venv .venv                 # hoặc py -3.10; xem các bản đã cài: py -0
.\.venv\Scripts\python -m pip install -r requirements.txt
Copy-Item .env.example .env            # không commit .env
curl.exe -L -o data/raw/User0_credit_card_transactions.csv "https://drive.google.com/uc?export=download&id=1H568_bffz3xeoKr91ubaQEl6cbhJ7xxQ"
```

Các script `.ps1` tự dùng `.venv`. Muốn gõ lệnh `python ...` trực tiếp thì kích hoạt venv trước: `.\.venv\Scripts\Activate.ps1`.
Nguồn và SHA-256 của dataset: [data/DATASET_SOURCE.md](../data/DATASET_SOURCE.md). Chưa có dataset vẫn chạy thử được với `data/samples/sample_20.csv`.

## 2. Kiểm tra môi trường

```powershell
powershell -ExecutionPolicy Bypass -File scripts\check_env.ps1
```

**Kiểm tra:** không còn dòng `[THIẾU]`. Các dòng `[CẢNH BÁO] ... chưa chạy` là bình thường trước bước 3.

## 3. Bật HDFS

```powershell
powershell -ExecutionPolicy Bypass -File scripts\start_hdfs.ps1
```

Script bật NameNode, DataNode (không format), chờ thoát safe mode rồi tạo thư mục `/credit_card_analytics/{processed/valid,processed/fraud,processed/rejected,exports}`.
**Kiểm tra:** cuối output có `"write_read_roundtrip": true`. Giao diện HDFS: http://localhost:9870

## 4. Bật Kafka

```powershell
powershell -ExecutionPolicy Bypass -File scripts\start_kafka_local.ps1
```

Broker chạy trong một cửa sổ cmd riêng (đóng cửa sổ là tắt Kafka). Script tạo topic `credit-card-transactions`.
**Kiểm tra:** output in `Topic: credit-card-transactions ... Leader: 1`.

## 5. Phát giao dịch và xử lý bằng Spark Streaming

Mở 2 cửa sổ PowerShell tại thư mục gốc repo, kích hoạt venv ở cả hai (`.\.venv\Scripts\Activate.ps1`).

```powershell
# Cửa sổ 1: Spark Structured Streaming chạy liên tục, Kafka -> lọc fraud, quy đổi VNĐ -> HDFS
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --trigger-sec 10

# Cửa sổ 2: producer gửi một giao dịch mỗi 1–5 giây
python -m src.ingestion.producer --sink kafka                                      # toàn bộ file (~17 giờ)
python -m src.ingestion.producer --sink kafka --csv data/samples/sample_20.csv     # thử nhanh 20 dòng
```

Không muốn chờ: phát lại nhanh rồi xử lý một lần.

```powershell
python -m src.ingestion.producer --sink kafka --min-interval 0 --max-interval 0
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --available-now
```

**Kiểm tra:** log Spark in `micro-batch {'batch_id': ..., 'valid': ...}` và HDFS có file trong `/credit_card_analytics/processed/valid`.

## 6. Airflow trong WSL: tổng hợp và xuất CSV mỗi ngày

Mở terminal WSL (Ubuntu) tại thư mục repo, ví dụ `cd /mnt/d/.../credit-card-streaming-analytics`.

```bash
bash scripts/airflow_wsl/setup_airflow.sh    # chạy MỘT LẦN: cài pandas vào ~/airflow_env, gắn DAG vào ~/airflow/dags
bash scripts/airflow_wsl/start_airflow.sh    # giữ terminal này mở; giao diện http://localhost:8080
```

Mở giao diện Airflow tại `http://localhost:8080` và đăng nhập bằng tài khoản Airflow 3 in ra trong log lúc khởi động. Bật DAG `credit_card_daily_analytics`, bấm **Trigger**.
Hoặc trigger bằng lệnh ở một terminal WSL khác:

```bash
bash scripts/airflow_wsl/trigger_dag.sh      # 1 lần
bash scripts/airflow_wsl/trigger_dag.sh 2    # 2 lần liên tiếp + so sánh CSV: kiểm tra không đếm trùng
```

**Kiểm tra:** 4 task `success`, `refresh_powerbi` là `skipped` khi chưa cấu hình Power BI Service.
HDFS có 11 file CSV trong `/credit_card_analytics/exports`. Chi tiết: [modules/airflow.md](modules/airflow.md).

**Chạy tự động lúc 00:00:** DAG có lịch `@daily` theo giờ Việt Nam. Muốn có lượt chạy tự động (loại `scheduled__`) thì
HDFS và cửa sổ `start_airflow.sh` phải còn mở qua 00:00, máy không tắt hay ngủ. Airflow không chạy bù lượt đã lỡ (`catchup=False`).

## 7. Power BI

Mở `powerbi/CreditCardAnalytics.pbip` bằng Power BI Desktop, đặt tham số `WebHdfsHost = http://127.0.0.1:9870`,
`WebHdfsUser` = user Windows của bạn, rồi **Refresh**. Chi tiết: [powerbi/README.md](../powerbi/README.md).

## 8. Kiểm thử tự động

```powershell
.\.venv\Scripts\python -m pytest tests -q -ra   # test Kafka/WebHDFS tự bỏ qua nếu dịch vụ chưa chạy
```

## Chạy nhanh chế độ LOCAL (không cần Kafka/Spark/HDFS)

```powershell
.\.venv\Scripts\python scripts/run_local_pipeline.py
```

Kết quả: `data/lake/run_<id>/processed/...`, CSV Power BI ở `data/exports/`, số liệu ở `deliverables/evidence/local_run_<id>.json`.

## Phương án phụ bằng Docker

Không dùng khi đã làm theo các bước trên. Giữ lại cho máy không cài được Kafka/Airflow:
`scripts\start_kafka.ps1` (Kafka trong Docker) và `docker compose --profile airflow up -d airflow` (Airflow 2.10 trong Docker,
cần `$env:HDFS_USER = $env:USERNAME`).

## Tổng hợp bằng PySpark và đối soát

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_spark_analytics.ps1   # bản PySpark, ghi exports_spark/ trên HDFS
.\.venv\Scripts\python scripts/reconcile_exports.py                       # đối soát bản pandas, bản PySpark và CSV gốc
```

## Lỗi thường gặp và cách xử lý

| Hiện tượng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `No module named pip` khi chạy `.\.venv\Scripts\python -m pip ...` | `.venv` được tạo bằng `uv` (không kèm pip) | `uv pip install -p .venv\Scripts\python.exe -r requirements.txt`. Đừng gõ `pip` trơn: lệnh đó cài vào Python hệ thống (vd. 3.13), pandas 2.2.2 phải tự biên dịch và báo `Could not parse vswhere.exe output` |
| `check_env.ps1` báo `PySpark 4.2.0, dự án cần 3.5.9` | venv cài theo `requirements.txt` cũ | `.\.venv\Scripts\python -m pip install -r requirements.txt` |
| Spark: `Python worker exited unexpectedly` / `Connection reset` | Biến `PYSPARK_PYTHON` toàn máy (do bài lab đặt) trỏ tới Python khác venv | Đã xử lý: code ghi đè `PYSPARK_PYTHON` bằng Python đang chạy |
| Spark: `'JavaPackage' object is not callable` | `SPARK_HOME` trỏ tới bản Spark khác phiên bản PySpark | Đã xử lý: script và code bỏ `SPARK_HOME`, dùng jar đi kèm PySpark |
| `hdfs_setup` lỗi ngay sau khi bật HDFS | NameNode còn ở safe mode | Đã xử lý: `start_hdfs.ps1` chờ `-safemode wait` |
| Kafka tự tắt sau vài phút, log ghi `all log dirs ... have failed` | Windows không cho đổi tên file segment khi Kafka xóa/nén log | Đã xử lý: `start_kafka_local.ps1` chạy với `log.retention.ms=-1` và `log.cleaner.enable=false` |
| Producer: `Unable to bootstrap from localhost:9092` | Kafka chưa chạy hoặc đã tắt | Chạy lại bước 4, xem cửa sổ "Kafka broker" |
| DAG `check_inputs` lỗi `Không có file processed/valid` | Chưa chạy bước 5 | Chạy Spark streaming trước, rồi trigger lại DAG |
| DAG `check_inputs` lỗi `Connection refused` tới `:9870` | HDFS chưa bật, hoặc WSL không gọi được Windows | Bước 3. Nếu vẫn lỗi: thêm `networkingMode=mirrored` vào `%USERPROFILE%\.wslconfig`, `wsl --shutdown`, hoặc `export WIN_HOST=<IP Windows>` |
| WSL báo `Failed to configure network (networkingMode Mirrored), falling back to networkingMode None` (mã `0x8007054f`), DAG không gọi được HDFS | Windows không dựng được mạng mirrored cho WSL (khởi động lại Windows thường không hết) | Chuyển WSL sang NAT: trong `%USERPROFILE%\.wslconfig` đổi thành `networkingMode=nat`, chạy `wsl --shutdown`, bật lại HDFS (bước 3) rồi Airflow (bước 6). `env.sh` tự dò HDFS qua IP gateway của WSL. Kiểm tra trong WSL: `curl -s -o /dev/null -w '%{http_code}' http://$(ip route show default \| awk '{print $3}'):9870/` phải ra `200` |
| WSL báo `cmd.exe: cannot execute binary file: Exec format error`, `env.sh` in `HDFS_USER=` (rỗng) | WSL mất interop với Windows (hay gặp sau khi đổi chế độ mạng) nên không lấy được `%USERNAME%` | `export HDFS_USER=<user Windows>` trước khi chạy `start_airflow.sh` / `trigger_dag.sh` |
| DAG lỗi quyền ghi HDFS | `HDFS_USER` khác user sở hữu thư mục | `export HDFS_USER=<user Windows>` trước khi chạy `start_airflow.sh` |
| Không thấy DAG trên giao diện Airflow | Chưa chạy `setup_airflow.sh` hoặc DAG import lỗi | Chạy lại `setup_airflow.sh`, xem `airflow dags list-import-errors` |
| `bash: $'\r': command not found` khi chạy `.sh` | File `.sh` bị đổi sang CRLF | Repo có `.gitattributes` giữ LF. Kiểm tra bằng `git ls-files --eol -- '*.sh'`. Nếu file báo `w/crlf`, mở riêng file bị lỗi trong trình soạn thảo và lưu lại với xuống dòng LF. |
| WebHDFS rất chậm (~21 giây/lần đọc) | Redirect DataNode dùng hostname máy, phân giải DNS chậm | `storage.webhdfs_datanode_host: 127.0.0.1` (đã đặt sẵn) |
| `Failed to delete ... spark-*\userFiles...` khi tắt Spark | Windows khóa file jar tạm | Vô hại |
| Thiếu `distutils` khi gọi `toPandas()` | PySpark 3.5.9 trên Python 3.12+ | Dùng Python 3.10/3.11 |
| `CAST_INVALID_INPUT` khi có dữ liệu lỗi | Phép ép kiểu nhận chuỗi sai khi ANSI bật | Đã dùng `try_cast` và kiểm tra định dạng tiền trước khi đổi kiểu |
| Ký tự tiếng Việt lỗi trong script `.ps1` | PowerShell 5.1 đọc file không BOM theo ANSI | Lưu `.ps1` dạng UTF-8 có BOM |

## Sinh lại báo cáo / slide

Xem [hướng dẫn sinh báo cáo và slide](../scripts/report/README.md).
