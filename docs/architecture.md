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
    HDFS -->|WebHDFS - CSV trong exports| BI[Power BI]
    Airflow[Airflow DAG @daily] -.-> Analytics
    Airflow -. refresh mô hình sau khi xuất CSV .-> BI
    Producer -. chế độ local .-> JSONL[data/stream/*.jsonl] -.-> LocalProc[local_processor.py]
    LocalProc -.-> Lake[(data/lake)]
```

## Ranh giới module

- `src/ingestion/`: đọc CSV, tạo message, phát Kafka/JSONL với khoảng nghỉ cấu hình được. [Ingestion](modules/kafka_tv1_walkthrough.md#tra-cứu-nhanh)
- `src/processing/`: kiểm tra, chuẩn hóa, tách valid/fraud/rejected, quy đổi VND (Spark và bản Python tương đương). [Processing](modules/processing.md)
- `src/storage/`: adapter Local/HDFS (WebHDFS), tạo layout HDFS. [Storage](modules/storage_analytics.md#storage)
- `src/analytics/`: tổng hợp, xuất CSV Power BI, đối soát. [Analytics](modules/storage_analytics.md#analytics)
- `airflow/dags/`: lập lịch hằng ngày và gọi refresh Power BI Service sau khi xuất CSV. [Airflow](modules/airflow.md)
- `powerbi/`: báo cáo PBIP và mô hình đọc CSV qua WebHDFS. [Power BI](../powerbi/README.md)

## Data contract

Xem [contracts/DATA_CONTRACT.md](../contracts/DATA_CONTRACT.md) và [contracts/kafka_message.schema.json](../contracts/kafka_message.schema.json).

| Giao diện | Bên xác nhận | Trạng thái |
|---|---|---|
| Kafka → Spark | TV1, TV2 | Đã cài đặt v1.0.0, chờ nhóm duyệt |
| Spark → HDFS | TV2, TV3 | Đã cài đặt v1.0.0, chờ nhóm duyệt |
| Analytics → Power BI | TV3, TV4 | Đã đối soát dữ liệu và KPI trên Desktop. Refresh Airflow trên Service còn chờ nghiệm thu. |
