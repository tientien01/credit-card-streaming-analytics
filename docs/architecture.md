# Kiến trúc

```mermaid
flowchart LR
    CSV[CSV data/raw] --> Producer[src/ingestion/producer.py]
    Producer -->|JSON, key=txn_id| Kafka[(Kafka topic credit-card-transactions)]
    Kafka --> Spark[src/processing/spark_streaming.py]
    FX[open.er-api.com API] --> Spark
    VCB[Vietcombank XML - scraping dự phòng] -.-> Spark
    Spark -->|processed/valid, fraud, rejected| HDFS[(HDFS /credit_card_analytics)]
    HDFS -->|WebHDFS| Analytics[src/analytics/aggregate.py]
    HDFS --> SparkAgg[src/analytics/spark_aggregate.py]
    Analytics -->|exports/*.csv| HDFS
    Analytics --> Local[data/exports/*.csv]
    Local --> BI[Power BI - chưa làm]
    Airflow[Airflow DAG @daily] -.-> Analytics
    Producer -. chế độ local .-> JSONL[data/stream/*.jsonl] -.-> LocalProc[local_processor.py]
    LocalProc -.-> Lake[(data/lake)]
```

## Ranh giới module

- `src/ingestion/`: đọc CSV, tạo message, phát Kafka/JSONL với khoảng nghỉ cấu hình được.
- `src/processing/`: kiểm tra, chuẩn hóa, tách valid/fraud/rejected, quy đổi VND (Spark và bản Python tương đương).
- `src/storage/`: adapter Local/HDFS (WebHDFS), tạo layout HDFS.
- `src/analytics/`: tổng hợp, xuất CSV Power BI, đối soát.
- `airflow/dags/`: lập lịch hằng ngày.
- `powerbi/`: dashboard (chưa có) — hướng dẫn ở `docs/modules/powerbi.md`.

## Data contract

Xem [contracts/DATA_CONTRACT.md](../contracts/DATA_CONTRACT.md) và [contracts/kafka_message.schema.json](../contracts/kafka_message.schema.json).

| Giao diện | Bên xác nhận | Trạng thái |
|---|---|---|
| Kafka → Spark | TV1, TV2 | Đã cài đặt v1.0.0, chờ nhóm duyệt |
| Spark → HDFS | TV2, TV3 | Đã cài đặt v1.0.0, chờ nhóm duyệt |
| Analytics → Power BI | TV3, TV4 | Đã cài đặt CSV; KPI/visual chờ TV4 |
