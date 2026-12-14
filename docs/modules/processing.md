# Processing (TV2) — `src/processing/`

| File | Vai trò |
|---|---|
| `transform.py` | Quy tắc chuẩn hóa/kiểm tra bản Python thuần — nguồn chân lý của contract |
| `spark_streaming.py` | Spark Structured Streaming: Kafka → `normalize_df` (cùng quy tắc, dùng hàm Spark SQL) → `foreachBatch` gắn tỷ giá → CSV trên HDFS |
| `local_processor.py` | Bộ xử lý không cần Spark (JSONL hoặc Kafka qua kafka-python), cùng layout đầu ra |
| `fx.py` | Tỷ giá USD→VND: API `open.er-api.com` → dự phòng scraping XML Vietcombank (cột Transfer) → tỷ giá tĩnh; cache TTL 1 giờ |

## Luồng Spark

1. `readStream.format("kafka")` (subscribe topic, `startingOffsets`, `maxOffsetsPerTrigger=5000`).
2. `from_json` (PERMISSIVE) → JSON hỏng thành `m = null` → `malformed_json`.
3. `normalize_df`: tính `reject_reason` theo thứ tự trong contract, `status ∈ {valid, fraud, rejected}`; dùng `try_cast`/`try_to_timestamp` để một bản ghi lỗi không làm hỏng micro-batch (Spark 4 bật ANSI).
4. `foreachBatch`: lấy tỷ giá (cache), `dropDuplicates(txn_id)`, ghi `processed/valid|fraud|rejected`, ghi số liệu từng batch vào `deliverables/evidence/*.jsonl`.
5. Checkpoint trên HDFS: `/credit_card_analytics/_checkpoints/...` — chạy lại sẽ tiếp tục từ offset đã commit.

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --available-now
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --trigger-sec 10 --timeout-sec 600
powershell -ExecutionPolicy Bypass -File scripts\demo_realtime.ps1 -Records 25
python -m src.processing.local_processor --source kafka --from-beginning --storage local --group-id demo
```

Tính tương đương Spark ↔ Python được kiểm bằng `tests/integration/test_spark_parity.py` (16 trường hợp hợp lệ/lỗi + JSON hỏng).

## Giới hạn

- Tỷ giá là tỷ giá hiện tại, áp cho dữ liệu lịch sử 2002–2020 (quyết định cần nhóm chốt).
- Khử trùng trong Spark chỉ trong phạm vi micro-batch; khử trùng toàn cục làm ở analytics.
- Chạy `local[2]` trên một máy; chưa thử cluster/YARN.
