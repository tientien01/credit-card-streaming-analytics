# Credit Card Streaming Analytics

Đồ án thực hành #9–#10 (HD10) — CSC17106: Xử lý phân tích dữ liệu trực tuyến.

## 1. Giới thiệu

Dự án xây dựng hệ thống mô phỏng và xử lý giao dịch thẻ tín dụng theo thời gian thực. Dữ liệu giao dịch từ CSV được gửi qua Kafka với khoảng thời gian ngẫu nhiên từ 1–5 giây, xử lý bằng Spark Streaming, lưu trữ trên Hadoop HDFS, tổng hợp và trực quan hóa bằng Power BI. Airflow hỗ trợ lập lịch cập nhật dữ liệu hằng ngày.

### Trạng thái (14/12/2026)

| Thành phần | Trạng thái | Minh chứng |
|---|---|---|
| Producer CSV → Kafka 4.3.1 cài trên máy (1–5 giây/giao dịch) | Đã chạy thật | `deliverables/evidence/e2e_20261214/`, `deliverables/evidence/kafka_local/` |
| Spark Structured Streaming 3.5.9: lọc fraud, chuẩn hóa, quy đổi VNĐ → HDFS | Đã chạy thật (local[2]) | `deliverables/evidence/e2e_20261214/spark359_batches.jsonl` |
| Tỷ giá: API → Web Scraping dự phòng → tỷ giá tĩnh | API đã chạy thật; nhánh dự phòng kiểm bằng unit test | `tests/unit/test_fx.py` |
| HDFS (Hadoop 3.2.4 single node) + adapter WebHDFS | Đã chạy thật | `deliverables/evidence/hdfs_export_manifest.json` |
| Thống kê merchant/ngày/tháng/năm + CSV cho Power BI | Đã chạy thật, đối soát khớp 100% | `deliverables/evidence/reconciliation.json` |
| Airflow 3.4 (WSL) DAG `credit_card_daily_analytics` | Trigger tay thành công, chạy lại không đếm trùng, báo lỗi đúng khi HDFS hỏng. Scheduler qua nhiều ngày chưa kiểm chứng | `deliverables/evidence/airflow_wsl/`, [docs/modules/airflow.md](docs/modules/airflow.md) |
| Power BI (PBIP) đọc CSV qua WebHDFS | Đã đối soát trên Power BI Desktop. Refresh trên Power BI Service chưa nghiệm thu | [powerbi/README.md](powerbi/README.md) |
| Chế độ local không cần Kafka/Spark/HDFS | Đã chạy thật | `deliverables/evidence/local_run_*.json` |

Dataset: IBM synthetic credit card transactions (dữ liệu **tổng hợp**, Apache 2.0) — xem [data/DATASET_SOURCE.md](data/DATASET_SOURCE.md).
Data contract: [contracts/DATA_CONTRACT.md](contracts/DATA_CONTRACT.md). Báo cáo: `deliverables/report/`, slide: `deliverables/slides/`.

### Cài đặt và chạy

Làm theo **[docs/setup.md](docs/setup.md)** (Kafka, Hadoop, Spark trên Windows; Airflow trong WSL). Tóm tắt:

```powershell
py -3.10 -m venv .venv; .\.venv\Scripts\python -m pip install -r requirements.txt
powershell -ExecutionPolicy Bypass -File scripts\check_env.ps1        # kiểm tra môi trường, chỉ cách sửa
powershell -ExecutionPolicy Bypass -File scripts\start_hdfs.ps1
powershell -ExecutionPolicy Bypass -File scripts\start_kafka_local.ps1
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --trigger-sec 10   # cửa sổ 1
.\.venv\Scripts\python -m src.ingestion.producer --sink kafka                        # cửa sổ 2
```

```bash
# Trong WSL, tại thư mục repo
bash scripts/airflow_wsl/setup_airflow.sh && bash scripts/airflow_wsl/start_airflow.sh
```

Chạy thử không cần hạ tầng: `.\.venv\Scripts\python scripts/run_local_pipeline.py`.

## 2. Kiến trúc dự kiến

```mermaid
flowchart LR
    CSV[CSV Dataset] --> Producer[Kafka Producer]
    Producer --> Kafka[Kafka Topic]
    Kafka --> Spark[Spark Streaming]
    FX[Exchange Rate API / Web Scraping] --> Spark
    Spark --> HDFS[Hadoop HDFS]
    HDFS --> Analytics[PySpark Analytics]
    Analytics --> Export[CSV Export]
    Export --> BI[Power BI]
    Airflow[Airflow] -. Daily scheduling .-> Analytics
    Airflow -. Refresh Power BI Service .-> BI
```

Chi tiết: [docs/architecture.md](docs/architecture.md).

## 3. Cấu trúc repository

```text
credit-card-streaming-analytics/
├── configs/                       # Cấu hình chung
├── contracts/                     # Quy ước dữ liệu giữa các phân hệ
├── data/
│   ├── raw/                       # Dataset CSV gốc
│   ├── samples/                   # Dữ liệu mẫu dùng chung
│   └── exports/                   # CSV kết quả xuất ra
├── src/
│   ├── ingestion/                 # TV1 - Kafka
│   ├── processing/                # TV2 - Spark Streaming và tỷ giá
│   ├── storage/                   # TV3 - Hadoop HDFS
│   └── analytics/                 # TV3 - Thống kê và xuất CSV
├── airflow/
│   └── dags/                      # TV3 - Lập lịch xử lý
├── powerbi/                       # TV4 - Dashboard
├── scripts/                       # Lệnh hỗ trợ cài đặt, chạy và tích hợp
├── tests/
│   ├── unit/                      # Kiểm thử từng chức năng
│   ├── integration/               # Kiểm thử giao tiếp giữa các phân hệ
│   └── e2e/                       # Kiểm thử toàn bộ pipeline
├── docs/
│   ├── modules/                   # Tài liệu kỹ thuật từng phân hệ
│   ├── architecture.md
│   ├── requirements.md
│   └── setup.md
├── deliverables/
│   ├── report/                    # Báo cáo
│   ├── slides/                    # Slide thuyết trình
│   └── evidence/                  # Minh chứng kiểm thử, demo
├── .env.example
├── .gitignore
├── CONTRIBUTING.md
└── README.md
```

### Chức năng của từng thư mục

| Thư mục | Chức năng | Phụ trách |
|---|---|---|
| `configs/` | Lưu cấu hình Kafka, Spark, HDFS và các cấu hình dùng chung; không chứa thông tin bí mật. | Cả nhóm, TV1 điều phối |
| `contracts/` | Thống nhất schema Kafka message, dữ liệu sau xử lý, đường dẫn lưu trữ và cấu trúc bảng CSV cung cấp cho Power BI. | Cả nhóm |
| `data/` | Quản lý dữ liệu đầu vào, dữ liệu mẫu và dữ liệu xuất ra ở môi trường local. Không thay thế HDFS. | Cả nhóm |
| `data/raw/` | Chứa CSV gốc dùng để mô phỏng giao dịch. Dữ liệu gốc không commit lên Git. | TV1 |
| `data/samples/` | Chứa bộ dữ liệu nhỏ dùng chung để phát triển, kiểm thử và demo; có thể commit nếu được phép chia sẻ. | Cả nhóm |
| `data/exports/` | Chứa kết quả CSV xuất về local nếu cần kiểm tra hoặc kết nối Power BI; không commit kết quả sinh tự động. | TV3, TV4 |
| `src/` | Chứa mã nguồn chính, phân chia theo trách nhiệm của các thành phần hệ thống. | TV1, TV2, TV3 |
| `src/ingestion/` | Đọc từng record CSV, tạo message theo contract và gửi tới Kafka topic với khoảng nghỉ ngẫu nhiên 1–5 giây; có thể bổ sung consumer kiểm thử. | TV1 |
| `src/processing/` | Nhận dữ liệu từ Kafka bằng Spark Streaming; kiểm tra fraud, chuẩn hóa ngày giờ, lấy tỷ giá qua API với phương án Web Scraping dự phòng, quy đổi VNĐ và ghi dữ liệu theo contract HDFS. | TV2 |
| `src/storage/` | Chứa mã hoặc script thiết lập HDFS, tạo thư mục và quản lý đường dẫn lưu trữ. | TV3 |
| `src/analytics/` | Tổng hợp số lượng và tổng giá trị giao dịch theo merchant, ngày, tháng, năm; chuẩn bị dữ liệu CSV và các phân tích mở rộng. | TV3 |
| `airflow/` | Chứa thành phần điều phối quy trình xử lý định kỳ. | TV3 |
| `airflow/dags/` | Một DAG `credit_card_daily_analytics` chạy hằng ngày: tổng hợp, xuất CSV lên HDFS, đối soát, refresh Power BI. Chạy bằng Airflow 3 trong WSL qua `scripts/airflow_wsl/`. | TV3 |
| `powerbi/` | Chứa dashboard `.pbix`, cấu hình hoặc tài liệu kết nối nguồn dữ liệu và mô tả KPI. | TV4 |
| `scripts/` | Chứa các script hỗ trợ khởi động hạ tầng, tạo topic, chạy từng phân hệ và kiểm tra tích hợp khi được triển khai. | Cả nhóm, TV1 điều phối |
| `tests/` | Chứa các kiểm thử tự động và kiểm thử tích hợp của dự án. | Cả nhóm |
| `tests/unit/` | Kiểm thử chức năng riêng lẻ như đọc CSV, chuyển đổi dữ liệu, quy đổi tiền và tổng hợp. | Từng thành viên |
| `tests/integration/` | Kiểm thử các giao diện Kafka–Spark, Spark–HDFS, Analytics–Power BI và các kết nối liên quan. | Các thành viên liên quan |
| `tests/e2e/` | Kiểm tra pipeline từ dữ liệu đầu vào đến đầu ra thống kê; xác minh dashboard khi phù hợp. | Cả nhóm, TV1 điều phối |
| `docs/` | Lưu yêu cầu, kiến trúc, hướng dẫn môi trường và tài liệu kỹ thuật chung. | Cả nhóm |
| `docs/modules/` | Mỗi thành viên mô tả cách cài đặt, chạy, kiểm thử và các lưu ý kỹ thuật của phân hệ mình. | Từng thành viên |
| `deliverables/` | Tập hợp các sản phẩm phục vụ nộp bài và vấn đáp. | Cả nhóm, TV4 điều phối |
| `deliverables/report/` | Lưu báo cáo đồ án. | TV4 điều phối |
| `deliverables/slides/` | Lưu slide thuyết trình. | TV4 điều phối |
| `deliverables/evidence/` | Lưu ảnh chụp, kết quả kiểm thử và minh chứng demo nhỏ; video lớn lưu ngoài Git. | Cả nhóm |

### Các file ở thư mục gốc và tài liệu chung

| File | Chức năng |
|---|---|
| `README.md` | Giới thiệu dự án, kiến trúc, cấu trúc thư mục và hướng dẫn bắt đầu. |
| `CONTRIBUTING.md` | Quy ước làm việc nhóm, branch, commit, Pull Request và kiểm thử. |
| `.env.example` | Mẫu biến môi trường; sao chép thành `.env` rồi điều chỉnh theo môi trường thực tế. |
| `.gitignore` | Loại trừ môi trường ảo, dữ liệu gốc, kết quả sinh tự động, log, checkpoint và các file không cần quản lý bằng Git. |
| `docs/requirements.md` | Các yêu cầu của đề bài HD10. |
| `docs/architecture.md` | Kiến trúc, ranh giới module và các data contract cần thống nhất. |
| `docs/setup.md` | Hướng dẫn thiết lập môi trường và danh sách phiên bản công nghệ cần xác nhận. |
| `.gitkeep` | File giữ chỗ để Git theo dõi thư mục trống; có thể xóa khi thư mục đã có file thực tế. |

## 4. Phân công phát triển

| Thành viên | Phạm vi chính | Thư mục chính |
|---|---|---|
| TV1 | Kafka Producer, repository, môi trường chung, message schema và tích hợp. | `src/ingestion/` |
| TV2 | Spark Streaming, lọc fraud, chuẩn hóa giao dịch và tỷ giá. | `src/processing/` |
| TV3 | Hadoop HDFS, thống kê, xuất CSV và lập lịch Airflow. | `src/storage/`, `src/analytics/`, `airflow/dags/` |
| TV4 | Power BI, đối soát dữ liệu, báo cáo, slide và minh chứng. | `powerbi/`, `deliverables/` |

Các thành viên có thể cùng đóng góp vào `configs/`, `contracts/`, `scripts/`, `tests/` và `docs/`. Mọi thay đổi ảnh hưởng đến giao diện dữ liệu cần được bên cung cấp và bên sử dụng thống nhất trước khi merge.

## 5. Bắt đầu phát triển

1. Đọc [yêu cầu](docs/requirements.md), [kiến trúc](docs/architecture.md) và [quy tắc cộng tác](CONTRIBUTING.md).
2. Đọc [hướng dẫn môi trường](docs/setup.md), thống nhất phiên bản công nghệ và cách kết nối giữa các phân hệ.
3. Tải [dataset CSV](https://drive.google.com/file/d/1H568_bffz3xeoKr91ubaQEl6cbhJ7xxQ/view) vào `data/raw/`.
4. Sao chép `.env.example` thành `.env` và chỉnh giá trị cho phù hợp với môi trường local. Không commit `.env`.
5. Thống nhất data contract trong `contracts/` trước khi triển khai các phân hệ phụ thuộc nhau.
6. Tạo feature branch cho đầu việc, kiểm thử và mở Pull Request theo `CONTRIBUTING.md`.

## 6. Tài liệu tham khảo nội bộ

- [Đề bài thực hành #9–#10 (HD10)](https://drive.google.com/file/d/1ipIIyiH6xGhnHYcr4LIxtVtADncDPzfc/view)
- [Bảng phân công nhóm](https://drive.google.com/file/d/1Qj5ifj9khInX4kaY2d4q5gk7nubOTtLQ/view)
- [Thư mục tài liệu thực hành](https://drive.google.com/drive/folders/1_uLGcePjXhC79J79B6T2OMa0LDwCw4Sr)

