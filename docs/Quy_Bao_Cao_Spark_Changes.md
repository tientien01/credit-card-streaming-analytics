# Báo cáo thay đổi Spark 3.5.9

**Nhánh `spark` · 10/12/2026**

Phần xử lý giao dịch đã chuyển từ **Spark/PySpark 4.2.0 sang 3.5.9**, cùng phiên bản với môi trường thực hành của nhóm. Khi khởi động job streaming, mã kiểm tra cả phiên bản PySpark và phiên bản Spark trong JVM. Luồng **CSV → Kafka → Spark Structured Streaming → HDFS** đã được kiểm tra với toàn bộ CSV gốc và qua một lượt demo gửi từng giao dịch.

## Các thay đổi để review

| Phần | Thay đổi | Tệp |
| --- | --- | --- |
| Phiên bản và Java | Ghim `pyspark==3.5.9`. Script lấy `JAVA_HOME` của cửa sổ PowerShell làm mặc định cho `SPARK_JAVA_HOME`. Các đường dẫn mẫu dùng ổ C. | [requirements.txt](../requirements.txt), [env.ps1](../scripts/env.ps1), [.env.example](../.env.example) |
| Kết nối Spark với Kafka | Dùng connector `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9`. Job dùng bộ JAR khớp phiên bản từ cache Ivy hoặc thư mục `SPARK_KAFKA_JARS_DIR`. Khi thiếu bộ JAR, Spark lấy từ Maven. | [spark_streaming.py](../src/processing/spark_streaming.py) |
| Đọc và chuẩn hóa message | Giải mã JSON bằng `from_json` với `_corrupt_record`. JSON hỏng được gắn `malformed_json`, đối tượng hợp lệ thiếu trường được gắn `missing_fields`. Dùng biểu thức SQL `try_cast` cho trường số nguyên, giữ `try_to_timestamp` cho ngày giờ và kiểm tra định dạng số tiền trước khi ép kiểu. | [spark_streaming.py](../src/processing/spark_streaming.py) |
| CSV trên HDFS | Các giao dịch đi vào `processed/valid`, `processed/fraud` hoặc `processed/rejected` theo kết quả xử lý. CSV của nhóm bị từ chối giữ nguyên khoảng trắng đầu và cuối trong `raw_json` để đối chiếu với message gốc. | [spark_streaming.py](../src/processing/spark_streaming.py) |
| Xuất bảng tổng hợp | Job PySpark ghi các bảng tổng hợp lên HDFS. Khi tạo bản sao CSV local, job chuyển các dòng đã tổng hợp sang pandas bằng `collect()` và `DataFrame.from_records()`. Thay đổi này xử lý lỗi thiếu `distutils` của đường `toPandas()` trên Python 3.12. | [spark_aggregate.py](../src/analytics/spark_aggregate.py) |
| Kiểm thử và hướng dẫn | Test xác nhận PySpark và Spark trong JVM đều là 3.5.9, rồi so sánh kết quả chuẩn hóa Spark với Python khi bật ANSI mode. Bổ sung ca số dạng `0.0`, JSON hỏng, đối tượng rỗng và CSV giữ nguyên `raw_json`. Tài liệu có cách chạy Kafka và Hadoop cài trực tiếp trên Windows. | [test_spark_parity.py](../tests/integration/test_spark_parity.py), [conftest.py](../tests/conftest.py), [setup.md](setup.md), [processing.md](modules/processing.md) |

## Kết quả kiểm thử

| Bài kiểm thử | Kết quả |
| --- | --- |
| Bộ kiểm thử Python và Spark | **42 bài đạt**. Hai bài tích hợp Kafka và WebHDFS cũng đạt khi chạy riêng với dịch vụ kiểm thử cách ly. |
| Kafka → Spark → HDFS với CSV gốc | Producer gửi đủ **19.963** giao dịch, **0 lỗi gửi**. Spark ghi **19.936 hợp lệ**, **27 fraud**, **0 rejected** qua **4 micro-batch**. Chạy lại cùng checkpoint cho **0** dòng mới, sau đó phát thêm một giao dịch để xác nhận Spark chỉ đọc **1** dòng mới. |
| Đối soát bảng tổng hợp | Bốn bảng theo merchant, ngày, tháng và năm khớp giữa pandas và PySpark về khóa, số lượng và số tiền. Với tỷ giá cố định **25.812,618974 VND/USD**, tổng giá trị tập hợp lệ là **1.620.374,41 USD** và **41.826.107.227 VND**. |
| Demo trực tiếp ngày 10/12/2026 | Producer phát **25** giao dịch với khoảng nghỉ thực đo từ **1,031 đến 4,987 giây**. Spark ghi 25 dòng hợp lệ, chạy lại cho 0 dòng mới, rồi ghi đúng 1 dòng sau khi phát giao dịch thứ 26. Kiểm tra HDFS xác nhận **26 dòng với 26 `txn_id` khác nhau**. |

Môi trường đã chạy là Windows với **Spark/PySpark 3.5.9**, **Scala 2.12**, **Java 8u504**, **Python 3.12.10**, **Kafka 3.8.1** và **Hadoop 3.2.4**. Lượt demo dùng tỷ giá API thực tế. Lượt đối soát toàn bộ CSV dùng tỷ giá cố định để kết quả có thể lặp lại.

## Khi thành viên nhóm chạy lại

1. Chọn đúng **Spark/PySpark 3.5.9** và đặt đường dẫn Spark, Java, Hadoop theo máy. Đặt CSV gốc tại `data/raw/User0_credit_card_transactions.csv` và khởi động Kafka cùng HDFS. [Hướng dẫn thiết lập](setup.md)
2. Chạy hai lệnh sau từ gốc repository để kiểm tra phiên bản và các ca hồi quy Spark.

   ~~~powershell
   python -c "import pyspark; print(pyspark.__version__, pyspark.__file__)"
   python -m pytest tests/integration/test_spark_parity.py -q -ra
   ~~~

3. Khi demo thủ công, tạo mã thời gian một lần với `Get-Date -Format 'yyyyMMdd-HHmmss-fff'`. Dùng cùng mã cho topic, thư mục output, checkpoint và log. Mở Spark trước khi chạy producer để quan sát micro-batch. Khi kiểm tra checkpoint, giữ nguyên topic và checkpoint của lượt đó rồi đối chiếu ba mốc **25 → 0 → 1**. [Cách chạy Spark và Kafka](setup.md#dùng-kafka-và-hadoop-cài-trực-tiếp-trên-windows)

Cảnh báo `Current batch is falling behind` cho biết một batch xử lý lâu hơn chu kỳ trigger. Trong lượt demo, các batch vẫn ghi đủ dữ liệu. Khi review commit, các tệp môi trường cá nhân, CSV gốc và log demo nằm trong quy tắc bỏ qua của Git. [Quy tắc .gitignore](../.gitignore)
