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

## 3. Kết quả và hạn chế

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

## 4. Chạy nhanh

1. Làm theo [hướng dẫn cài đặt Windows + WSL](docs/setup.md) để tạo môi trường Python, tải dữ liệu và kiểm tra môi trường.
2. Trong PowerShell, lần lượt [bật HDFS](docs/setup.md#3-bật-hdfs), [bật Kafka](docs/setup.md#4-bật-kafka) và [chạy Spark Streaming cùng producer](docs/setup.md#5-phát-giao-dịch-và-xử-lý-bằng-spark-streaming).
3. Trong WSL, [chạy Airflow và xuất CSV](docs/setup.md#6-airflow-trong-wsl-tổng-hợp-và-xuất-csv-mỗi-ngày). Sau đó [mở Power BI Desktop và nạp dữ liệu](docs/setup.md#7-power-bi).

Để chạy thử khi chưa có Kafka, Spark và HDFS, xem [chế độ local](docs/setup.md#chạy-nhanh-chế-độ-local-không-cần-kafkasparkhdfs). Nếu dùng container, xem [phương án Docker](docs/setup.md#phương-án-phụ-bằng-docker).

## 5. Cấu trúc repository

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

## 6. Thành viên và phân công

| Thành viên | MSSV | Phân hệ | Phạm vi |
|---|---|---|---|
| Võ Ngọc Tiến | 23120370 | Kafka & tích hợp (TV1) | Kafka producer, môi trường chung, hướng dẫn chạy, kiểm thử end-to-end |
| Phạm Thuý Quy | 23120079 | Spark & tỷ giá (TV2) | Spark Streaming, lọc fraud, chuẩn hóa, tỷ giá API/Web Scraping, quy đổi VNĐ |
| Trần Minh Trọng | 23120100 | Hadoop & Airflow (TV3) | HDFS, thống kê và xuất CSV, DAG Airflow hằng ngày |
| Nguyễn Ngọc Như Quỳnh | 23120080 | Power BI & hồ sơ (TV4) | Dashboard, đối soát số liệu, báo cáo, slide, video |
