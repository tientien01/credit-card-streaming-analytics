# Ingestion (TV1) — `src/ingestion/`

| File | Vai trò |
|---|---|
| `csv_reader.py` | Đọc CSV từng dòng, kiểm tra header, tạo message theo `contracts/kafka_message.schema.json`, gán `txn_id` xác định |
| `producer.py` | Gửi message tới Kafka (`KafkaSink`, key = `txn_id`, `acks=all`) hoặc file JSONL (`JsonlSink`, chế độ local); nghỉ `uniform(min,max)` giây giữa hai message |

```powershell
python -m src.ingestion.producer --sink kafka                                   # 1–5 giây (configs/pipeline.yaml)
python -m src.ingestion.producer --sink kafka --min-interval 0 --max-interval 0 # phát lại nhanh
python -m src.ingestion.producer --sink kafka --max-records 25 --seed 7 --stats-out deliverables/evidence/x.json
python -m src.ingestion.producer --sink jsonl --output data/stream/messages.jsonl
```

Thống kê trả về: số message, thời gian, tổng/min/max khoảng nghỉ đã lên kế hoạch (`planned_wait_*`) và khoảng cách đo thực tế giữa hai lần gửi (`measured_gap_*`, gồm cả độ trễ gửi).

Kiểm thử: `tests/unit/test_ingestion.py`, `tests/integration/test_services.py::test_kafka_produce_consume`.

Xem [các bước bật Kafka](../setup.md#4-bật-kafka) để chạy thử hoặc [walkthrough Kafka](kafka_tv1_walkthrough.md) để đọc luồng code từ producer tới Spark, xem minh chứng kiểm thử và chuẩn bị vấn đáp.
