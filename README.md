# Credit Card Streaming Analytics

Đồ án thực hành #9–#10 (HD10), môn CSC17106 – Xử lý phân tích dữ liệu trực tuyến.

Hệ thống mô phỏng giao dịch thẻ tín dụng theo thời gian thực: giao dịch trong file CSV được gửi qua **Kafka**,
xử lý bằng **Spark Structured Streaming**, lưu trên **Hadoop HDFS**, tổng hợp hằng ngày bằng **Airflow**
và trực quan hóa bằng **Power BI**.

## 1. Tổng quan

- **Bài toán:** theo dõi giao dịch thẻ tín dụng gần thời gian thực, loại giao dịch gian lận khỏi số liệu giao dịch thành công,
  quy đổi số tiền sang VNĐ, thống kê theo merchant và thời gian, cập nhật dashboard mỗi ngày.
- **Dữ liệu:** `User0_credit_card_transactions.csv`, 19.963 giao dịch (2002–2020) do IBM sinh bằng mô phỏng,
  **không phải dữ liệu thật**, giấy phép Apache 2.0. Nguồn, mã SHA-256 và cách tải: [data/DATASET_SOURCE.md](data/DATASET_SOURCE.md).
- **Quy tắc nghiệp vụ:**
  - Giao dịch `Is Fraud? = Yes` **không** tính là giao dịch thành công, nhưng được lưu riêng để phân tích fraud.
  - Số tiền USD được quy đổi sang VNĐ theo tỷ giá lấy từ API. API lỗi thì dùng Web Scraping (Vietcombank),
    cả hai cùng lỗi thì dùng tỷ giá tĩnh có gắn nhãn nguồn.
  - Mỗi giao dịch có khóa `txn_id` cố định, nên phát lại cùng một file không làm số liệu bị đếm trùng.

## 2. Kiến trúc

```mermaid
flowchart LR
    CSV[CSV giao dịch] --> Producer[Kafka Producer<br/>1–5 giây/giao dịch]
    Producer --> Kafka[(Kafka topic<br/>credit-card-transactions)]
    Kafka --> Spark[Spark Structured Streaming<br/>lọc fraud, chuẩn hóa, quy đổi VNĐ]
    FX[Tỷ giá: API → Web Scraping → tỷ giá tĩnh] --> Spark
    Spark --> HDFS[(HDFS /credit_card_analytics<br/>processed/valid · fraud · rejected)]
    HDFS --> DAG[Airflow DAG hằng ngày<br/>tổng hợp, đối soát]
    DAG --> Exports[(HDFS exports/<br/>11 file CSV)]
    Exports -->|WebHDFS| BI[Power BI]
    DAG -. refresh Power BI Service .-> BI
```

| Thành phần | Công nghệ (phiên bản đã chạy) | Chạy ở đâu | Cổng |
|---|---|---|---|
| Producer | Python, `kafka-python` | Windows | |
| Message broker | Kafka 4.3.1, KRaft 1 node | Windows | 9092 |
| Xử lý luồng | PySpark 3.5.9 (`local[2]`), connector `spark-sql-kafka-0-10_2.12` | Windows | |
| Lưu trữ | Hadoop HDFS 3.2.4, 1 NameNode + 1 DataNode, truy cập qua WebHDFS | Windows | 9000, 9870 |
| Lập lịch | Airflow 3.4.0 (`airflow standalone`) | WSL Ubuntu 22.04 | 8080 |
| Trực quan hóa | Power BI Desktop, project PBIP | Windows | |

Chi tiết: [docs/architecture.md](docs/architecture.md). Schema giữa các phân hệ: [contracts/DATA_CONTRACT.md](contracts/DATA_CONTRACT.md).

## 3. Đáp ứng yêu cầu đề bài

| Yêu cầu | Cách thực hiện | File chính | Minh chứng |
|---|---|---|---|
| 1. Kafka đọc từng dòng CSV, gửi lên topic sau mỗi 1–5 giây ngẫu nhiên | Producer đọc từng dòng, tạo message JSON theo contract, chờ `uniform(1, 5)` giây giữa hai lần gửi | [src/ingestion/producer.py](src/ingestion/producer.py) | 20 message cách nhau 1,85–4,99 giây: `deliverables/evidence/e2e_20261214/producer_sample20.json` |
| 2. Spark Streaming lọc fraud, biến đổi dữ liệu, quy đổi VNĐ (API + Web Scraping dự phòng) | Structured Streaming đọc topic, parse JSON, tách valid/fraud/rejected, chuẩn hóa ngày `dd/mm/yyyy`, giờ `hh:mm:ss`, quy đổi `amount_vnd` | [src/processing/spark_streaming.py](src/processing/spark_streaming.py), [transform.py](src/processing/transform.py), [fx.py](src/processing/fx.py) | `deliverables/evidence/e2e_20261214/spark359_batches.jsonl`; nhánh dự phòng tỷ giá: [tests/unit/test_fx.py](tests/unit/test_fx.py) |
| 3. Hadoop lưu dữ liệu sau xử lý | Spark ghi CSV vào `processed/valid`, `processed/fraud`, `processed/rejected` trên HDFS, có checkpoint | [src/storage/](src/storage/) | `deliverables/evidence/hdfs_export_manifest.json` |
| 4. Power BI đọc CSV từ Hadoop, thống kê số lượng và tổng giá trị theo merchant, ngày, tháng, năm | Tổng hợp thành 11 CSV trên HDFS (`agg_by_merchant`, `agg_by_day`, `agg_by_month`, `agg_by_year`…); Power BI đọc qua WebHDFS | [src/analytics/aggregate.py](src/analytics/aggregate.py), [powerbi/](powerbi/) | Đối soát khớp 100%: `deliverables/evidence/reconciliation.json` |
| 5. Airflow lập lịch để dữ liệu Power BI được cập nhật mỗi ngày | DAG `credit_card_daily_analytics` chạy 00:00 hằng ngày: kiểm tra đầu vào → tổng hợp, xuất CSV → đối soát → ghi mốc refresh → refresh Power BI Service | [airflow/dags/credit_card_daily.py](airflow/dags/credit_card_daily.py) | `deliverables/evidence/airflow_wsl/` |

**Phân tích thời gian thực (\*):** dashboard có các trang Tổng quan, Phân tích giao dịch, Chi tiết merchant,
Rủi ro & vận hành và Phân tích fraud. Các trang này trả lời các câu hỏi về khung giờ, thành phố, merchant, fraud,
giao dịch nối tiếp, giao dịch giá trị lớn, ngày thường/cuối tuần và lỗi theo người dùng.
Xem [powerbi/README.md](powerbi/README.md).

## 4. Kết quả và hạn chế

Lần chạy toàn bộ dataset ngày 14/12/2026, tỷ giá 26.075,64 VNĐ/USD lấy từ API:

| Chỉ số | Giá trị |
|---|---|
| Giao dịch đọc vào | 19.963 |
| Giao dịch thành công (không gồm fraud) | 19.936 |
| Giao dịch fraud được tách riêng | 27 |
| Số merchant | 543 |
| Tổng giá trị giao dịch thành công | 1.620.374,41 USD ≈ 42.252.299.956 VNĐ |

- Kiểm thử tự động: 50 test đạt (khi Kafka và HDFS đang chạy).
- Airflow: trigger 2 lần trong cùng ngày cho 11 file CSV giống hệt nhau (không đếm trùng). Khi HDFS không truy cập được, DAG báo lỗi rõ ràng.
- Đã làm lại toàn bộ hướng dẫn trên một bản clone mới với môi trường Python mới và cho cùng kết quả: `deliverables/evidence/clean_clone_20261214/`.

**Hạn chế:**

- Lịch chạy tự động lúc 00:00 qua nhiều ngày chưa được kiểm chứng, mới kiểm bằng trigger thủ công.
- Refresh trên Power BI Service cần workspace, gateway và tài khoản ứng dụng nên chưa nghiệm thu. Trên Power BI Desktop, bấm **Refresh** để nạp CSV mới.
- Giao dịch 2002–2020 được quy đổi theo tỷ giá ngày chạy, không theo tỷ giá lịch sử. Tổng VNĐ vì vậy thay đổi theo ngày chạy.
- Giao dịch có `Errors?` (ví dụ `Insufficient Balance`) vẫn được tính là thành công vì đề chỉ yêu cầu loại fraud; số giao dịch lỗi được đếm riêng ở cột `error_count`.
- Kafka, HDFS và Spark chạy trên một máy, chưa thử trên cụm nhiều node.

## 5. Chạy nhanh

Cần cài sẵn theo các bài lab: Python 3.10/3.11, JDK 17 và JDK 8, Kafka, Hadoop 3.2.x, WSL2 Ubuntu với Airflow 3.x.
Phiên bản đã kiểm chứng, hướng dẫn đầy đủ và bảng lỗi thường gặp: **[docs/setup.md](docs/setup.md)**.

PowerShell, tại thư mục gốc repo:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
curl.exe -L -o data/raw/User0_credit_card_transactions.csv "https://drive.google.com/uc?export=download&id=1H568_bffz3xeoKr91ubaQEl6cbhJ7xxQ"
powershell -ExecutionPolicy Bypass -File scripts\check_env.ps1        # kiểm tra môi trường, chỉ cách sửa
powershell -ExecutionPolicy Bypass -File scripts\start_hdfs.ps1
powershell -ExecutionPolicy Bypass -File scripts\start_kafka_local.ps1
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --trigger-sec 10   # cửa sổ 1
.\.venv\Scripts\python -m src.ingestion.producer --sink kafka                        # cửa sổ 2
```

Terminal WSL, tại thư mục repo:

```bash
bash scripts/airflow_wsl/setup_airflow.sh    # chạy một lần
bash scripts/airflow_wsl/start_airflow.sh    # giao diện http://localhost:8080
bash scripts/airflow_wsl/trigger_dag.sh      # terminal khác: trigger DAG thủ công
```

Power BI: mở `powerbi/CreditCardAnalytics.pbip`, đặt `WebHdfsHost = http://127.0.0.1:9870` và `WebHdfsUser`, rồi **Refresh**.

Chạy thử không cần Kafka, Spark, HDFS: `.\.venv\Scripts\python scripts/run_local_pipeline.py`.

## 6. Cấu trúc repository

```text
credit-card-streaming-analytics/
├── airflow/dags/                  # DAG credit_card_daily_analytics
├── configs/pipeline.yaml          # Cấu hình chung (ghi đè được bằng biến môi trường)
├── contracts/                     # Data contract: schema Kafka message, HDFS, CSV cho Power BI
├── data/
│   ├── raw/                       # Dataset gốc (không commit)
│   ├── samples/sample_20.csv      # 20 dòng mẫu để thử nhanh
│   └── exports/                   # CSV xuất ra máy (không commit)
├── src/
│   ├── ingestion/                 # Đọc CSV, Kafka producer
│   ├── processing/                # Spark Streaming, chuẩn hóa, tỷ giá
│   ├── storage/                   # Adapter HDFS (WebHDFS) và local, tạo thư mục HDFS
│   ├── analytics/                 # Tổng hợp, xuất CSV, đối soát, refresh Power BI
│   └── common/                    # Đọc cấu hình, schema
├── powerbi/                       # Project Power BI (PBIP): báo cáo và mô hình dữ liệu
├── scripts/
│   ├── *.ps1                      # Bật HDFS, Kafka, chạy Spark, kiểm tra môi trường (Windows)
│   ├── airflow_wsl/               # Cài đặt, khởi động, trigger Airflow (WSL)
│   └── report/                    # Sinh báo cáo, slide
├── tests/                         # unit, integration, e2e
├── docs/                          # Hướng dẫn cài đặt, kiến trúc, tài liệu từng phân hệ
└── deliverables/
    ├── report/                    # Báo cáo
    ├── slides/                    # Slide thuyết trình
    └── evidence/                  # Minh chứng chạy thật: log, số liệu từng lần chạy
```

## 7. Tài liệu

| Nội dung | Tài liệu |
|---|---|
| Cài đặt, chạy từng bước, lỗi thường gặp | [docs/setup.md](docs/setup.md) |
| Yêu cầu đề bài | [docs/requirements.md](docs/requirements.md) |
| Kiến trúc | [docs/architecture.md](docs/architecture.md) |
| Data contract | [contracts/DATA_CONTRACT.md](contracts/DATA_CONTRACT.md) |
| Kafka | [docs/modules/ingestion.md](docs/modules/ingestion.md), [docs/modules/kafka_tv1_walkthrough.md](docs/modules/kafka_tv1_walkthrough.md) |
| Spark Streaming, tỷ giá | [docs/modules/processing.md](docs/modules/processing.md), [docs/Quy_Bao_Cao_Spark_Changes.md](docs/Quy_Bao_Cao_Spark_Changes.md) |
| HDFS, thống kê | [docs/modules/storage_analytics.md](docs/modules/storage_analytics.md) |
| Airflow | [docs/modules/airflow.md](docs/modules/airflow.md) |
| Power BI | [powerbi/README.md](powerbi/README.md), [docs/modules/powerbi-user-guide.md](docs/modules/powerbi-user-guide.md), [docs/modules/powerbi-implementation-report.md](docs/modules/powerbi-implementation-report.md) |
| Báo cáo, slide | [deliverables/report/](deliverables/report/), [deliverables/slides/](deliverables/slides/) |
| Video demo | Bổ sung sau |
| Đề bài, bảng phân công, tài liệu thực hành | [Đề bài HD10](https://drive.google.com/file/d/1ipIIyiH6xGhnHYcr4LIxtVtADncDPzfc/view) · [Bảng phân công](https://drive.google.com/file/d/1Qj5ifj9khInX4kaY2d4q5gk7nubOTtLQ/view) · [Tài liệu thực hành](https://drive.google.com/drive/folders/1_uLGcePjXhC79J79B6T2OMa0LDwCw4Sr) |

## 8. Thành viên và phân công

| Thành viên | MSSV | Phân hệ | Phạm vi |
|---|---|---|---|
| Võ Ngọc Tiến | 23120370 | Kafka & tích hợp (TV1) | Kafka producer, môi trường chung, hướng dẫn chạy, kiểm thử end-to-end |
| Phạm Thuý Quy | 23120079 | Spark & tỷ giá (TV2) | Spark Streaming, lọc fraud, chuẩn hóa, tỷ giá API/Web Scraping, quy đổi VNĐ |
| Trần Minh Trọng | 23120100 | Hadoop & Airflow (TV3) | HDFS, thống kê và xuất CSV, DAG Airflow hằng ngày |
| Nguyễn Ngọc Như Quỳnh | 23120080 | Power BI & hồ sơ (TV4) | Dashboard, đối soát số liệu, báo cáo, slide, video |

## 9. Quy tắc cộng tác

Xem [CONTRIBUTING.md](CONTRIBUTING.md). Mỗi đầu việc làm trên một nhánh riêng và gộp vào `main` qua Pull Request.
Không commit `.env`, dataset gốc, checkpoint, log chạy, file đề bài và bảng phân công.
