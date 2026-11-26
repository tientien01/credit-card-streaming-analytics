# Kiến trúc dự kiến

```mermaid
flowchart LR
    CSV[CSV] --> Producer[Kafka Producer]
    Producer --> Kafka[Kafka Topic]
    Kafka --> Spark[Spark Streaming]
    FX[FX API / Web Scraping] --> Spark
    Spark --> HDFS[Hadoop HDFS]
    HDFS --> Analytics[PySpark Analytics CSV]
    Analytics --> BI[Power BI]
    Airflow[Airflow] -. daily orchestration .-> Analytics
    Airflow -. refresh mechanism TBD .-> BI
```

## Ranh giới module

- `src/ingestion/`: đọc CSV và phát dữ liệu; consumer debug nếu cần.
- `src/processing/`: nhận Kafka, kiểm tra, chuẩn hóa, quy đổi tiền.
- `src/storage/`: thiết lập HDFS và đường dẫn lưu trữ.
- `src/analytics/`: tổng hợp, xuất CSV.
- `airflow/dags/`: lập lịch hằng ngày.
- `powerbi/`: dashboard và hướng dẫn kết nối dữ liệu.

## Data contract cần thống nhất

| Giao diện | Bên xác nhận | Nội dung |
|---|---|---|
| Kafka → Spark | TV1, TV2 | Topic, JSON schema, kiểu dữ liệu, null, key |
| Spark → HDFS | TV2, TV3 | Schema, đường dẫn, định dạng, checkpoint |
| Analytics → Power BI | TV3, TV4 | CSV, cột, KPI, refresh |

Các interface và công nghệ triển khai chi tiết chưa được nhóm phê duyệt.
