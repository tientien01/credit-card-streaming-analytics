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

Script `demo_realtime.ps1` khởi động demo với Kafka trong Docker. Với Kafka và Hadoop cài trực tiếp trên Windows, xem các bước [bật HDFS](../setup.md#3-bật-hdfs), [bật Kafka](../setup.md#4-bật-kafka) và [chạy Spark Streaming](../setup.md#5-phát-giao-dịch-và-xử-lý-bằng-spark-streaming).

## Chuyển sang Spark 3.5.9 và kết quả kiểm thử

Phần xử lý giao dịch đã chuyển từ **Spark/PySpark 4.2.0 sang 3.5.9** trên nhánh `spark` ngày 10/12/2026. Khi khởi động job streaming, mã kiểm tra cả phiên bản PySpark và phiên bản Spark trong JVM. [Phiên bản dependency](../../requirements.txt) · [Cấu hình Java](../../scripts/env.ps1) · [Biến môi trường mẫu](../../.env.example)

- Script lấy `JAVA_HOME` của phiên PowerShell làm mặc định khi chưa đặt `SPARK_JAVA_HOME`.
- Connector Kafka là `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9`. Job dùng bộ JAR khớp phiên bản từ cache Ivy hoặc thư mục `SPARK_KAFKA_JARS_DIR`. Khi thiếu bộ JAR, Spark lấy từ Maven. [Job streaming](../../src/processing/spark_streaming.py)
- Khi tạo bản sao CSV local, job tổng hợp PySpark chuyển các dòng đã tổng hợp sang pandas bằng `collect()` và `DataFrame.from_records()`. Thay đổi này xử lý lỗi thiếu `distutils` của đường `toPandas()` trong môi trường Python 3.12 dùng để kiểm thử đợt chuyển phiên bản. [Job tổng hợp](../../src/analytics/spark_aggregate.py)
- Test xác nhận PySpark và Spark trong JVM đều là 3.5.9, rồi so sánh kết quả chuẩn hóa Spark với Python khi bật ANSI mode. Các ca gồm số dạng `0.0`, JSON hỏng, đối tượng rỗng và CSV giữ nguyên `raw_json`. [Test Spark](../../tests/integration/test_spark_parity.py) · [Cấu hình kiểm thử](../../tests/conftest.py)

| Bài kiểm thử | Kết quả của đợt chuyển phiên bản |
| --- | --- |
| Bộ kiểm thử Python và Spark | **42 bài đạt**. Hai bài tích hợp Kafka và WebHDFS cũng đạt khi chạy riêng với dịch vụ kiểm thử cách ly. |
| Kafka → Spark → HDFS với CSV gốc | Producer gửi đủ **19.963** giao dịch, **0 lỗi gửi**. Spark ghi **19.936 hợp lệ**, **27 fraud**, **0 rejected** qua **4 micro-batch**. Chạy lại cùng checkpoint cho **0** dòng mới, sau đó phát thêm một giao dịch để xác nhận Spark chỉ đọc **1** dòng mới. |
| Đối soát bảng tổng hợp | Bốn bảng theo merchant, ngày, tháng và năm khớp giữa pandas và PySpark về khóa, số lượng và số tiền. Với tỷ giá cố định **25.812,618974 VND/USD**, tổng giá trị tập hợp lệ là **1.620.374,41 USD** và **41.826.107.227 VND**. |
| Demo trực tiếp ngày 10/12/2026 | Producer phát **25** giao dịch với khoảng nghỉ thực đo từ **1,031 đến 4,987 giây**. Spark ghi 25 dòng hợp lệ, chạy lại cho 0 dòng mới, rồi ghi đúng 1 dòng sau khi phát giao dịch thứ 26. Kiểm tra HDFS xác nhận **26 dòng với 26 `txn_id` khác nhau**. |

Môi trường của đợt kiểm thử là Windows với **Spark/PySpark 3.5.9**, **Scala 2.12**, **Java 8u504**, **Python 3.12.10**, **Kafka 3.8.1** và **Hadoop 3.2.4**. Lượt demo dùng tỷ giá API thực tế. Lượt đối soát toàn bộ CSV dùng tỷ giá cố định để kết quả có thể lặp lại. Tỷ giá 25.812,618974 là giá API lấy ngày 27/11/2026 ([manifest](../../deliverables/evidence/hdfs_export_manifest.json)), sau đó được giữ cố định. Các con số trong mục này thuộc đợt chuyển phiên bản ngày 10/12/2026. Bản cài hiện tại dùng Kafka 4.3.1, và lần chạy pytest đầy đủ sau đó có 43 bài đạt ([log](../../deliverables/evidence/pytest_report.txt)). Xem phiên bản dùng cho quy trình hiện tại trong [hướng dẫn cài đặt](../setup.md).

Để kiểm tra lại phiên bản và chạy test Spark, dùng các lệnh sau ở thư mục gốc repo, trong môi trường Python của dự án.

```powershell
python -c "import pyspark; print(pyspark.__version__, pyspark.__file__)"
python -m pytest tests/integration/test_spark_parity.py -q -ra
```

Khi demo thủ công, tạo mã thời gian một lần với `Get-Date -Format 'yyyyMMdd-HHmmss-fff'`. Dùng cùng mã cho topic, thư mục output, checkpoint và log. Mở Spark trước khi chạy producer để quan sát micro-batch. Khi kiểm tra checkpoint, giữ nguyên topic và checkpoint của lượt đó rồi đối chiếu ba mốc **25 → 0 → 1**.

Cảnh báo `Current batch is falling behind` cho biết một batch xử lý lâu hơn chu kỳ trigger. Trong lượt demo, các batch vẫn ghi đủ dữ liệu.

## Giới hạn

- Tỷ giá là tỷ giá hiện tại, áp cho dữ liệu lịch sử 2002–2020 (quyết định cần nhóm chốt).
- Khử trùng trong Spark chỉ trong phạm vi micro-batch; khử trùng toàn cục làm ở analytics.
- Chạy `local[2]` trên một máy; chưa thử cluster/YARN.
