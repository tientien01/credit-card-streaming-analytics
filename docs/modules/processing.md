# Processing (TV2) — `src/processing/`

| File | Vai trò |
|---|---|
| `transform.py` | Quy tắc chuẩn hóa/kiểm tra bản Python thuần — nguồn chân lý của contract |
| `spark_streaming.py` | Spark Structured Streaming: Kafka → `normalize_df` (cùng quy tắc, dùng hàm Spark SQL) → `foreachBatch` gắn tỷ giá → CSV trên HDFS |
| `local_processor.py` | Bộ xử lý không cần Spark (JSONL hoặc Kafka qua kafka-python), cùng layout đầu ra |
| `fx.py` | Tỷ giá USD→VND: API `open.er-api.com` → dự phòng scraping XML Vietcombank (cột Transfer) → tỷ giá tĩnh; cache TTL 1 giờ |

## Luồng Spark

1. `readStream.format("kafka")` (subscribe topic, `startingOffsets`, `maxOffsetsPerTrigger=5000`).
2. `parse_messages` gọi `from_json` ở chế độ `PERMISSIVE` với trường `_corrupt_record`. JSON hỏng được gắn `malformed_json`, còn đối tượng hợp lệ thiếu trường được gắn `missing_fields`.
3. `normalize_df` xác định trạng thái `valid`, `fraud` hoặc `rejected` theo contract. Spark 3.5.9 dùng biểu thức SQL `try_cast` cho các trường số nguyên và `try_to_timestamp` cho ngày giờ. Regex kiểm tra số tiền trước khi đổi kiểu.
4. `foreachBatch` lấy tỷ giá từ cache hoặc nguồn đã cấu hình, bỏ trùng `txn_id` trong batch, ghi CSV và số liệu từng batch. Khi ghi `processed/rejected`, job giữ cả khoảng trắng đầu và cuối của `raw_json` để truy vết chính xác.
5. Checkpoint trên HDFS: `/credit_card_analytics/_checkpoints/...` — chạy lại sẽ tiếp tục từ offset đã commit.

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --available-now
powershell -ExecutionPolicy Bypass -File scripts\run_spark_stream.ps1 --trigger-sec 10 --timeout-sec 600
powershell -ExecutionPolicy Bypass -File scripts\demo_realtime.ps1 -Records 25
python -m src.processing.local_processor --source kafka --from-beginning --storage local --group-id demo
```

`tests/integration/test_spark_parity.py` đối chiếu Spark 3.5.9 với Python, kể cả số biểu diễn dưới dạng `0.0`, JSON hỏng và đối tượng JSON rỗng. Script `demo_realtime.ps1` khởi động demo với Kafka trong Docker. Xem [hướng dẫn dùng Kafka cài trực tiếp](../setup.md#dùng-kafka-và-hadoop-cài-trực-tiếp-trên-windows).

## Giới hạn

- Tỷ giá là tỷ giá hiện tại, áp cho dữ liệu lịch sử 2002–2020 (quyết định cần nhóm chốt).
- Khử trùng trong Spark chỉ trong phạm vi micro-batch; khử trùng toàn cục làm ở analytics.
- Chạy `local[2]` trên một máy; chưa thử cluster/YARN.
