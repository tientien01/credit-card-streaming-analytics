# Phân hệ Kafka & tích hợp (TV1): đọc hiểu code theo flow

Tài liệu này giải thích toàn bộ code thuộc các task K01–K06 của TV1 (Võ Ngọc Tiến). Nội dung đi theo đúng thứ tự dữ liệu chạy qua hệ thống: khởi động Kafka → producer đọc CSV và gửi → Kafka lưu → consumer/Spark đọc. Mỗi file được mô tả theo cùng một khuôn: **mục đích → input → output → cơ chế → chỗ cần quan tâm**.

Ký hiệu: 🆕 = file thêm ngày 12/12/2026 (chạy Kafka trên máy, kiểm thử, báo cáo); các file còn lại có từ commit prototype trước.

## Tra cứu nhanh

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

Kiểm thử: `tests/unit/test_ingestion.py`, `tests/integration/test_services.py::test_kafka_produce_consume`. Xem [các bước bật Kafka](../setup.md#4-bật-kafka) để chạy thử.

---

## Mục lục

1. [Bức tranh tổng thể](#1-bức-tranh-tổng-thể)
2. [Flow 1: Khởi động Kafka](#2-flow-1-khởi-động-kafka)
3. [Flow 2: Producer phát giao dịch](#3-flow-2-producer-phát-giao-dịch)
4. [Flow 3: Kafka lưu message](#4-flow-3-kafka-lưu-message)
5. [Flow 4: Phía đọc, consumer và Spark Streaming](#5-flow-4-phía-đọc-consumer-và-spark-streaming)
6. [Flow 5: Kiểm thử 20 message](#6-flow-5-kiểm-thử-20-message)
7. [Chi tiết từng file](#7-chi-tiết-từng-file)
8. [Sự cố khi chạy Kafka trên Windows](#8-sự-cố-khi-chạy-kafka-trên-windows)
9. [Bảng lệnh nhanh](#9-bảng-lệnh-nhanh)
10. [Câu hỏi vấn đáp có thể gặp](#10-câu-hỏi-vấn-đáp-có-thể-gặp)

---

## 1. Bức tranh tổng thể

```mermaid
flowchart LR
    CSV["data/raw/*.csv<br/>19.963 dòng, 15 cột"] --> R["csv_reader.py<br/>dòng CSV → message dict"]
    R --> P["producer.py<br/>nghỉ 1–5 s, gửi"]
    P -- "key = txn_id<br/>value = JSON" --> K[("Kafka broker<br/>localhost:9092<br/>topic credit-card-transactions")]
    K --> S["Spark Structured Streaming<br/>(TV2) spark_streaming.py"]
    K --> C["kafka-console-consumer /<br/>kafka_sample_test.py"]
    S --> H[("HDFS (TV3)")]
    CFG["configs/pipeline.yaml + .env<br/>config.py"] -.-> R
    CFG -.-> P
    CT["contracts/ + schema.py<br/>định dạng message"] -.-> R
    CT -.-> S
```

Phần TV1 chịu trách nhiệm là **từ file CSV tới topic Kafka**, cộng với việc **bảo đảm Spark đọc được topic đó** (K04). Ranh giới bàn giao với TV2 gồm bốn thứ:

| Bàn giao | Giá trị |
|---|---|
| Broker | `localhost:9092` |
| Topic | `credit-card-transactions` (1 partition, replication factor 1) |
| Key | `txn_id`, chuỗi UTF-8, ví dụ `U0-C0-R000001` |
| Value | JSON UTF-8 theo `contracts/kafka_message.schema.json` |

### Task ↔ file

| Task | File chính |
|---|---|
| K01: Repo & môi trường | `scripts/start_kafka_local.ps1` 🆕, `scripts/start_kafka.ps1`, `docker-compose.yml`, `scripts/env.ps1`, `configs/pipeline.yaml`, `.env.example`, `src/common/config.py` |
| K02: CSV & schema message | `contracts/DATA_CONTRACT.md`, `contracts/kafka_message.schema.json`, `src/common/schema.py`, `data/samples/sample_20.csv` 🆕 |
| K03: Producer | `src/ingestion/csv_reader.py`, `src/ingestion/producer.py` |
| K04: Kiểm thử Kafka → Spark | `scripts/kafka_sample_test.py` 🆕, `tests/unit/test_ingestion.py`, `tests/integration/test_services.py` (sửa 🆕) |
| K05–K06: Tích hợp, demo | `scripts/run_full_stack.ps1`, `scripts/demo_realtime.ps1` (vẫn gọi Docker, xem mục 8) |
| Báo cáo | `scripts/report/build_kafka_report.js` 🆕 → `deliverables/report/Bao_cao_Kafka_TV1_Vo_Ngoc_Tien.docx` 🆕 |
| Minh chứng | `deliverables/evidence/kafka_local/*` 🆕 |

---

## 2. Flow 1: Khởi động Kafka

Lệnh:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\start_kafka_local.ps1
```

```mermaid
sequenceDiagram
    participant U as Bạn (PowerShell)
    participant S as start_kafka_local.ps1
    participant W as Cửa sổ cmd "Kafka broker"
    participant J as JVM kafka.Kafka
    U->>S: chạy script
    S->>S: . env.ps1 (cd về repo, đặt biến)
    S->>S: KAFKA_HOME, JAVA_HOME (JDK 17)
    S->>S: TCP tới 127.0.0.1:9092?
    alt cổng đã mở
        S-->>U: "Kafka đã chạy sẵn"
    else chưa mở
        S->>S: có logs/meta.properties? nếu không → kafka-storage format
        S->>W: Start-Process cmd /k kafka-server-start.bat ... --override log.retention.ms=-1 --override log.cleaner.enable=false
        W->>J: kafka-run-class.bat → java ... kafka.Kafka config\server.properties
        J->>J: nạp metadata KRaft, mở 9093 (controller) rồi 9092 (broker)
        loop tối đa 60 lần × 2 s
            S->>S: TCP 9092?
        end
    end
    S->>J: kafka-topics --create --if-not-exists credit-card-transactions
    S->>J: kafka-topics --describe
    S-->>U: in Partition 0, Leader 1, Isr 1
```

### Input và output

| | Nội dung |
|---|---|
| **Input** | Biến môi trường (tùy chọn) `KAFKA_HOME` (mặc định: `env.ps1` tự tìm `C:\Kafka\kafka_*`, `C:\kafka\kafka_*`, `C:\kafka_*`), `KAFKA_JAVA_HOME` hoặc `JAVA_HOME` (JDK 17+); tham số `-Topic` (mặc định `credit-card-transactions`), `-Partitions` (mặc định 1); file `%KAFKA_HOME%\config\server.properties` (Kafka 4.x) hoặc `config\kraft\server.properties` (Kafka 3.x) |
| **Output** | Một cửa sổ cmd tên **"Kafka broker"** đang chạy JVM Kafka; cổng **9092** (client) và **9093** (controller) mở; topic tồn tại; màn hình in mô tả topic |
| **Tác dụng phụ** | Lần đầu tiên có thể format thư mục `log.dirs`. Không sửa `server.properties` |

### Bên trong broker khi khởi động (KRaft)

Kafka 4.x **không còn ZooKeeper**. `server.properties` có `process.roles=broker,controller`, nghĩa là một tiến trình đóng cả hai vai:

- **Controller** (cổng 9093): giữ metadata của cụm (có topic nào, partition nào, leader là ai) trong log nội bộ `__cluster_metadata`. Khi khởi động, nó đọc lại log này.
- **Broker** (cổng 9092): nhận và trả message cho client. Mỗi partition là một thư mục trong `log.dirs`, ví dụ `logs\credit-card-transactions-0\`, chứa các file segment `.log` (dữ liệu), `.index`, `.timeindex`.

Lần đầu dùng, thư mục `log.dirs` phải được **format** (`kafka-storage.bat format --standalone -t <cluster-id>`) để ghi `meta.properties` (cluster.id, node.id). Máy bạn đã format từ Lab 3, nên script bỏ qua bước này.

### Chỗ cần quan tâm trong `start_kafka_local.ps1`

- **Kiểm tra cổng bằng TCP** (`Test-KafkaUp` mở socket tới 127.0.0.1:9092), không dùng `kafka-topics --list`. Lý do: `.bat` trả mã 0 kể cả khi không có broker, nên dựa vào mã thoát sẽ báo sai là Kafka đang chạy.
- **`--override log.retention.ms=-1`**: tắt việc xóa segment quá hạn, chỉ trong phiên chạy này. Nếu thiếu, khoảng 20 giây sau khi khởi động broker sẽ tự tắt (mục 8, lỗi 4).
- **`--override log.cleaner.enable=false`** (thêm 14/12/2026): tắt bộ nén log của `__consumer_offsets`. Khi topic này đã tích đủ dữ liệu, bộ nén cũng đổi tên file segment và gây đúng lỗi trên, broker tắt sau vài phút (mục 8, lỗi 4).
- **`KAFKA_LOG4J_OPTS`** chỉ tới `config/log4j2.yaml` cho broker và `config/tools-log4j2.yaml` cho các lệnh tool, viết đường dẫn bằng `/`. Đường dẫn mặc định dùng `\` nên log4j không đọc được.
- **`cmd /k` với đường dẫn tương đối** (thư mục làm việc = KAFKA_HOME): tránh việc cmd bỏ mất dấu ngoặc kép.
- Dòng `DEPRECATED: A Log4j 1.x configuration file has been detected` là cảnh báo do chính `.bat` của Kafka in ra (một lệnh `findstr` nhận nhầm). Có thể bỏ qua.
- **Dừng Kafka** = đóng cửa sổ "Kafka broker" (hoặc `bin\windows\kafka-server-stop.bat`).
- File phải lưu **UTF-8 có BOM**, nếu không PowerShell 5.1 đọc sai chữ tiếng Việt và báo lỗi cú pháp.

### Phương án Docker (cho thành viên không cài Kafka)

`scripts/start_kafka.ps1` chạy `docker compose up -d kafka` (image `apache/kafka:3.9.1`, container `cc-kafka`, cũng là KRaft, cổng 9092), rồi tạo topic bằng `docker exec cc-kafka /opt/kafka/bin/kafka-topics.sh`. Hai phương án cho **cùng địa chỉ `localhost:9092`**, nên code Python không cần sửa gì. Lưu ý: không chạy cả hai cùng lúc vì sẽ tranh cổng 9092.

---

## 3. Flow 2: Producer phát giao dịch

Lệnh:

```powershell
python -m src.ingestion.producer --sink kafka            # 1–5 giây/giao dịch
```

```mermaid
flowchart TD
    A["main(argv)"] --> B["load_config()<br/>pipeline.yaml + .env + biến môi trường"]
    B --> C["argparse: --csv --topic --min/max-interval<br/>--max-records --start-row --seed --stats-out"]
    C --> D["iter_messages(csv)<br/>generator, đọc lười từng dòng"]
    C --> E["KafkaSink(bootstrap, topic)<br/>tạo KafkaProducer"]
    D --> F["stream_messages(msgs, sink, min, max, rng)"]
    E --> F
    F --> G{"message đầu?"}
    G -- "không" --> H["sleep(uniform(min,max))"]
    G -- "có" --> I
    H --> I["sink.send(msg)<br/>producer.send(topic, key, value)"]
    I --> F
    F -- "hết dòng" --> J["sink.close()<br/>flush + close (trong finally)"]
    J --> K["stats: messages_sent, gap min/max/mean,<br/>kafka_send_errors → log + --stats-out JSON"]
```

### Từng bước, kèm ví dụ thật

**Bước 1: Nạp cấu hình** (`src/common/config.py`). Đọc `configs/pipeline.yaml`, sau đó nạp `.env` vào biến môi trường (không ghi đè biến đã có), rồi áp các biến trong `ENV_OVERRIDES`. Ví dụ `KAFKA_TOPIC` ghi đè `kafka.topic`, `PRODUCER_MIN_INTERVAL` ghi đè `producer.min_interval_sec`. Thứ tự ưu tiên: **tham số dòng lệnh > biến môi trường/.env > pipeline.yaml**.

**Bước 2: Đọc một dòng CSV** (`csv_reader.iter_messages`). Input là dòng số 1 của file:

```
User,Card,Year,Month,Day,Time,Amount,Use Chip,Merchant Name,Merchant City,Merchant State,Zip,MCC,Errors?,Is Fraud?
0,0,2002,9,1,06:21,$134.09,Swipe Transaction,3527213246127876953,La Verne,CA,91750.0,5300,,No
```

- Trước khi đọc dòng nào, hàm kiểm tra header có đủ 15 cột trong `SOURCE_COLUMNS`. Thiếu cột thì ném `SourceSchemaError`, producer dừng mà chưa gửi gì.
- `source_row` = số thứ tự dòng dữ liệu, bắt đầu từ 1 ngay sau header.

**Bước 3: Đổi dòng thành message** (`csv_reader.row_to_message`). Output là một dict:

```json
{
  "schema_version": "1.0.0", "source_row": 1,
  "user": "0", "card": "0", "year": "2002", "month": "9", "day": "1", "time": "06:21",
  "amount": "$134.09", "use_chip": "Swipe Transaction", "merchant_name": "3527213246127876953",
  "merchant_city": "La Verne", "merchant_state": "CA", "zip": "91750.0", "mcc": "5300",
  "errors": "", "is_fraud": "No",
  "txn_id": "U0-C0-R000001", "produced_at": "2026-12-12T06:20:17.624+00:00"
}
```

- Tên cột đổi sang snake_case theo `SOURCE_TO_MESSAGE` (`Is Fraud?` → `is_fraud`).
- **Giá trị giữ nguyên dạng chuỗi**, chỉ bỏ khoảng trắng hai đầu. Producer không lọc fraud, không đổi tiền, không sửa ngày giờ. Những việc đó thuộc Spark (TV2).
- `txn_id = U<user>-C<card>-R<source_row 6 chữ số>`: **khóa xác định**, phát lại cùng file thì ra cùng khóa.
- Dòng thừa cột: `csv.DictReader` gom phần thừa vào khóa `None`, code ghi số cột thừa vào `_extra_fields` để Spark loại dòng đó (`column_count_mismatch`).

**Bước 4: Điều nhịp** (`producer.stream_messages`). Từ message thứ hai trở đi, chờ `rng.uniform(min_interval, max_interval)` giây rồi mới gửi. `--seed` cố định `random.Random`, nên chạy lại ra đúng chuỗi khoảng nghỉ cũ. Hàm đo hai thứ: khoảng nghỉ đã lên kế hoạch (`planned_wait_*`) và khoảng cách thực tế giữa hai lần gửi (`measured_gap_*`).

**Bước 5: Gửi** (`KafkaSink.send`). `producer.send(topic, key=txn_id, value=msg)`:

- `key_serializer`: chuỗi → bytes UTF-8. `value_serializer`: dict → `json.dumps(ensure_ascii=False)` → bytes UTF-8.
- `send` **bất đồng bộ**: message vào bộ đệm, thư viện gom theo `linger_ms=5` rồi gửi theo lô. Lỗi gửi được báo qua callback `_on_error`, callback này tăng `kafka_send_errors`.
- `acks="all"`: chỉ coi là thành công khi broker ghi nhận (với 1 broker là leader đã ghi). `retries=5`: tự gửi lại khi lỗi tạm thời.

**Bước 6: Kết thúc.** Trong `finally`, `close()` gọi `flush(timeout=60)` để chờ mọi message trong bộ đệm được gửi xong, rồi đóng kết nối. Thống kê được in ra log, và ghi file JSON nếu có `--stats-out`.

### Input và output của producer

| | Nội dung |
|---|---|
| **Input** | File CSV (mặc định `data/raw/User0_credit_card_transactions.csv`); cấu hình (bootstrap, topic, khoảng nghỉ); tham số dòng lệnh |
| **Output** | Message trong topic Kafka; log `Thống kê producer: {...}`; file JSON thống kê (nếu có `--stats-out`); giá trị trả về của `main()` là dict thống kê (được `kafka_sample_test.py` dùng lại) |
| **Chế độ không có Kafka** | `--sink jsonl` ghi cùng nội dung message ra `data/stream/messages.jsonl` |

---

## 4. Flow 3: Kafka lưu message

Khi broker nhận message `U0-C0-R000001`:

```mermaid
flowchart LR
    M["message<br/>key=U0-C0-R000001"] --> PT["chọn partition<br/>(topic có 1 partition → partition 0)"]
    PT --> L["ghi nối vào segment .log<br/>logs/credit-card-transactions-0/"]
    L --> O["gán offset tăng dần<br/>0, 1, 2, …<br/>+ timestamp do broker ghi"]
    O --> ACK["trả ack cho producer (acks=all)"]
```

- **Offset** là số thứ tự của message trong partition, bắt đầu từ 0 và không bao giờ đổi. Với 1 partition và 1 producer gửi tuần tự, offset trùng thứ tự dòng CSV: dòng 1 → offset 0, …, dòng 19.963 → offset 19.962. Lệnh `kafka-get-offsets` trả `cc-full-replay:0:19963` nghĩa là offset kế tiếp sẽ là 19963, tức đã có đúng 19.963 message.
- **Message được giữ lại sau khi đọc.** Kafka không xóa message khi có người đọc, nên nhiều consumer (Spark, console consumer, script kiểm thử) đọc cùng topic độc lập với nhau, mỗi bên tự nhớ mình đã đọc đến offset nào.
- Message chỉ bị xóa theo **retention**. Trên máy này retention bị tắt trong phiên chạy (mục 8), nên message được giữ mãi.
- Vì chỉ có 1 partition nên **thứ tự giao dịch được bảo toàn tuyệt đối**. Đổi lại, không chia việc đọc cho nhiều consumer song song được.

---

## 5. Flow 4: Phía đọc, consumer và Spark Streaming

Phần này giải thích **cách Spark đọc Kafka** (đoạn đầu của `src/processing/spark_streaming.py`, thuộc S02 của TV2). Logic xử lý nghiệp vụ (tỷ giá, ghi HDFS) chỉ được nhắc đến ở mức cần để hiểu luồng.

### 5.1 Spark đọc topic

```python
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", args.bootstrap_servers)   # localhost:9092
       .option("subscribe", args.topic)                             # credit-card-transactions
       .option("startingOffsets", args.starting_offsets)            # mặc định "earliest"
       .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger) # mặc định 5000
       .option("failOnDataLoss", "false")
       .load())
```

| Option | Ý nghĩa | Hệ quả thấy được |
|---|---|---|
| `subscribe` | Đọc mọi partition của topic | Tên topic phải khớp đúng bàn giao |
| `startingOffsets` | Lần chạy **đầu tiên** (chưa có checkpoint) bắt đầu từ đâu: `earliest` = offset 0, `latest` = chỉ message mới đến | Demo realtime dùng `latest` (chỉ nhận message phát sau khi Spark sẵn sàng); chạy lại toàn bộ dùng `earliest` |
| `maxOffsetsPerTrigger` | Tối đa bao nhiêu message mỗi micro-batch | Phát lại 19.963 message → 4 batch: 5000 + 5000 + 5000 + 4963 (khớp `spark_stream_batches.jsonl`) |
| `failOnDataLoss=false` | Offset trong checkpoint không còn trên broker (topic bị tạo lại, dữ liệu bị xóa) thì chạy tiếp thay vì dừng | Thuận tiện khi dev, nhưng **có thể bỏ sót dữ liệu mà không báo**. Khi đổi broker, nên dùng checkpoint mới |

Mỗi bản ghi Kafka đến Spark là một dòng có các cột: `key`, `value` (binary), `topic`, `partition`, `offset`, `timestamp`, `timestampType`. Code **chỉ dùng `value`**:

```python
parsed = (raw.select(F.col("value").cast("string").alias("raw"))                 # bytes → chuỗi JSON
          .withColumn("m", F.from_json("raw", message_schema(), {"mode": "PERMISSIVE"})))
normalized = normalize_df(parsed)
```

- `message_schema()` dựng `StructType` từ **chính `SOURCE_TO_MESSAGE` trong `schema.py`**. Producer và Spark dùng chung một danh sách trường, nên đổi contract ở một chỗ là cả hai bên theo.
- Mọi trường đều đọc dạng `StringType` (trừ `source_row`, `_extra_fields`), đúng với việc producer giữ nguyên chuỗi.
- `PERMISSIVE`: JSON hỏng **không làm sập job**. `normalize_df` gán `reject_reason` (`malformed_json`, `missing_fields:...`, `invalid_time`, `invalid_amount`, …) và `status` ∈ {`valid`, `fraud`, `rejected`}.

### 5.2 Micro-batch và trigger

Structured Streaming không xử lý từng message riêng lẻ mà gom thành **micro-batch** theo trigger:

| Chế độ | Cách gọi | Hành vi |
|---|---|---|
| Liên tục | mặc định, `trigger(processingTime="<n> seconds")`, n = `--trigger-sec` (mặc định 10 theo `processing.spark_trigger_sec`) | Cứ n giây kiểm tra offset mới và xử lý một batch. Demo realtime dùng `--trigger-sec 5 --timeout-sec ...` |
| Xử lý hết rồi dừng | `--available-now` → `trigger(availableNow=True)` | Đọc hết offset đang có tại thời điểm bắt đầu (vẫn chia theo `maxOffsetsPerTrigger`), xong thì dừng. Dùng khi nạp toàn bộ file |

Mỗi batch đi vào `foreachBatch(write_batch)`: đếm số message → `dropDuplicates(["txn_id"])` trong batch → gắn tỷ giá, tính `amount_vnd` → ghi CSV theo `status` vào `processed/valid|fraud|rejected` → ghi một dòng metric vào `*_batches.jsonl`.

### 5.3 Offset và checkpoint: Spark nhớ mình đã đọc đến đâu

```mermaid
sequenceDiagram
    participant K as Kafka (partition 0)
    participant S as Spark driver
    participant CP as Checkpoint (thư mục)
    participant OUT as Output (HDFS/local)
    S->>CP: đọc offsets/ và commits/ (nếu có)
    S->>K: hỏi offset mới nhất
    S->>CP: ghi offsets/<batch K> = [a, b)
    S->>K: đọc message offset a … b-1
    S->>OUT: foreachBatch: ghi CSV (append)
    S->>CP: ghi commits/<batch K>
    Note over S,CP: Chết trước khi ghi commits/K → lần sau chạy lại batch K với đúng [a, b)
```

- Spark **không dùng consumer group của Kafka để lưu tiến độ**. Offset nằm trong thư mục checkpoint (mặc định `<output-root>/_checkpoints/spark_stream`), gồm `offsets/` (dự định đọc gì) và `commits/` (đã xong batch nào).
- **Chạy lại** khi đã có checkpoint: bỏ qua `startingOffsets` và tiếp tục từ offset sau batch đã commit, nên chỉ xử lý message mới.
- **Chết giữa batch**: batch được làm lại với đúng khoảng offset cũ. Vì sink là CSV append, một batch có thể bị ghi hai lần (**at-least-once**). Trùng lặp được khử nhờ `txn_id` xác định: `dropDuplicates` trong batch, và bước thống kê khử trùng toàn cục.
- **Checkpoint gắn với topic/broker cụ thể.** Checkpoint cũ trỏ tới offset của Kafka Docker, nên khi chuyển sang Kafka trên máy (topic mới, offset làm lại từ 0) phải dùng thư mục checkpoint mới.

### 5.4 Ví dụ dòng thời gian (20 message, trigger 5 giây)

```
t(s)  Producer                         Kafka offset   Spark
0.0   gửi R000001                      0
4.6   gửi R000002                      1
5.0                                                   batch 0: đọc [0, 2) → 2 message
8.4   gửi R000003                      2
10.0                                                  batch 1: đọc [2, 3) → 1 message
12.5  gửi R000004                      3
15.0                                                  batch 2: đọc [3, 4)
...
```

Dữ liệu đến cách nhau 1–5 giây, còn Spark chốt batch mỗi 5 giây, nên mỗi batch có 0–5 message. Batch rỗng thì `write_batch` bỏ qua. Lần demo ngày 27/11: 25 message thành 10 batch, đủ 25/25.

### 5.5 So sánh các phía đọc

| Phía đọc | Bắt đầu từ | Lưu tiến độ ở đâu | Dùng để |
|---|---|---|---|
| Spark Structured Streaming | `startingOffsets` (lần đầu) rồi checkpoint | Thư mục checkpoint | Pipeline chính |
| `kafka-console-consumer --from-beginning` | offset 0 | Không lưu gì (mỗi lần chạy dùng một group mới) | Xem tay, chụp minh chứng |
| `kafka_sample_test.py` | offset 0 (`auto_offset_reset="earliest"`, group mới `verify-<topic>`) | Không commit (`enable_auto_commit=False`) | Đối chiếu tự động |

### 5.6 Trạng thái kiểm chứng

- Spark đọc và parse được message: **đã kiểm chứng ngày 27/11/2026 trên Kafka Docker** (19.963 message, 0 lỗi parse; demo realtime 25/25).
- Trên Kafka cài trên máy (12/12/2026), message có cùng định dạng và nội dung khớp CSV từng trường (mục 6). **Spark chưa chạy lại được** vì lỗi môi trường Spark: tải connector qua `spark.jars.packages` thì treo, dùng jar local thì báo `NoClassDefFoundError: scala/collection/IterableOnce`. Cần TV2 xử lý classpath.

---

## 6. Flow 5: Kiểm thử 20 message

```powershell
python scripts/kafka_sample_test.py                 # giữ topic kiểm thử (mặc định)
python scripts/kafka_sample_test.py --delete-topic  # không nên dùng trên Windows
```

```mermaid
flowchart TD
    A["đọc sample_20.csv<br/>→ 20 dòng kỳ vọng"] --> B["KafkaAdminClient tạo topic<br/>cc-sample20-&lt;thời điểm&gt;"]
    B --> C["producer.main(--csv sample_20 --topic ... --min 1 --max 5 --seed 20)"]
    C --> D["KafkaConsumer đọc từ offset 0<br/>dừng sau 10 s không có message"]
    D --> E{"5 phép kiểm tra"}
    E --> E1["count_ok: nhận 20/20"]
    E --> E2["order_ok: offset 0…19 liên tục"]
    E --> E3["fields_ok: 15 trường == CSV, key == txn_id, source_row đúng"]
    E --> E4["interval_ok: khoảng cách timestamp broker ∈ [0,75; 5,25] s"]
    E --> E5["producer_errors_ok: kafka_send_errors = 0"]
    E1 & E2 & E3 & E4 & E5 --> F["sample20_test.json<br/>passed = true/false; exit code 0/1"]
```

| | Nội dung |
|---|---|
| **Input** | `data/samples/sample_20.csv`; broker `localhost:9092`; tham số khoảng nghỉ (mặc định 1–5), `--seed` |
| **Output** | `deliverables/evidence/kafka_local/sample20_test.json` (kết quả, từng khoảng cách, từng message), `sample20_test_producer.json` (thống kê producer), dòng tóm tắt `ĐẠT`/`KHÔNG ĐẠT` |
| **Kết quả 12/12/2026** | 20/20, 0 sai lệch, khoảng cách 1,417–4,983 s, ĐẠT |

Chỗ cần quan tâm:

- Khoảng cách được đo bằng **timestamp do broker ghi** (`rec.timestamp`), không phải đồng hồ của producer. Đây là bằng chứng khách quan rằng message thật sự đến Kafka theo nhịp 1–5 giây.
- Dung sai ±0,25 s (`GAP_TOLERANCE_SEC`) bù cho thời gian gửi và độ phân giải mili giây.
- Mặc định **không xóa topic**, vì trên Windows xóa topic làm broker tự tắt (mục 8).

---

## 7. Chi tiết từng file

### 7.1 `configs/pipeline.yaml`
- **Mục đích:** cấu hình chung cho toàn pipeline.
- **Phần của TV1:** `dataset.csv_path`; `producer.min_interval_sec`/`max_interval_sec` (1.0/5.0), `random_seed`, `max_records`, `start_row`; `kafka.bootstrap_servers` (`localhost:9092`), `topic`. Số partition và replication factor của topic do `scripts/start_kafka_local.ps1` quyết định (1 và 1).
- **Cần quan tâm:** không ghi mật khẩu hay khóa vào đây. Muốn thay đổi trên một máy thì dùng `.env`.

### 7.2 `.env.example` → `.env`
- **Mục đích:** ghi đè cấu hình theo từng máy. `.env` nằm trong `.gitignore`, không commit.
- **Input/Output:** các dòng `KEY=VALUE`, được `config.py` đọc vào biến môi trường.

### 7.3 `src/common/config.py`
- **Mục đích:** một hàm `load_config()` dùng chung cho mọi module.
- **Input:** `configs/pipeline.yaml`, `.env`, biến môi trường. **Output:** dict cấu hình.
- **Cơ chế:** `yaml.safe_load`, rồi `_load_dotenv` (dùng `setdefault`, không ghi đè biến đã đặt trong shell), rồi áp `ENV_OVERRIDES` có ép kiểu (`float` cho khoảng nghỉ).
- `resolve_path()`: đường dẫn tương đối tính theo gốc repo, nên chạy từ thư mục nào cũng đúng.
- **Cần quan tâm:** muốn biến môi trường mới có tác dụng thì phải thêm vào `ENV_OVERRIDES`.

### 7.4 `src/common/schema.py`
- **Mục đích:** hằng số contract dùng chung giữa producer và Spark.
- **Nội dung:** `CONTRACT_VERSION="1.0.0"`, `SOURCE_COLUMNS` (15 cột CSV bắt buộc), `SOURCE_TO_MESSAGE` (ánh xạ cột → trường message), `MESSAGE_FIELDS`, `REQUIRED_MESSAGE_FIELDS` (Spark dùng để bắt `missing_fields`).
- **Cần quan tâm:** đây là **điểm nối giữa TV1 và TV2**. Đổi tên trường ở đây thì cả `csv_reader` lẫn `message_schema()` của Spark đổi theo. Nhớ cập nhật luôn `contracts/kafka_message.schema.json` và tăng `CONTRACT_VERSION`.

### 7.5 `contracts/kafka_message.schema.json` và `contracts/DATA_CONTRACT.md`
- **Mục đích:** tài liệu hóa định dạng message (JSON Schema 2020-12) và toàn bộ hợp đồng dữ liệu CSV → Kafka → Spark → HDFS.
- **Cần quan tâm:** `additionalProperties: false`, nên trường lạ là vi phạm contract. Trạng thái hiện tại là "đề xuất, chờ nhóm xác nhận".

### 7.6 `src/ingestion/csv_reader.py`
- **Mục đích:** đổi CSV nguồn thành chuỗi message.
- **Input:** đường dẫn CSV, `start_row`, `max_records`, encoding. **Output:** generator các dict message (mục 3, bước 3).
- **Hàm:** `make_txn_id`, `row_to_message`, `iter_messages`, exception `SourceSchemaError`.
- **Cần quan tâm:** đọc lười (generator), nên file lớn không tốn bộ nhớ. `produced_at` được gán lúc **tạo** message, sát trước khi gửi, theo giờ UTC.

### 7.7 `src/ingestion/producer.py`
- **Mục đích:** điều nhịp và gửi message (mục 3, bước 4–6).
- **Lớp/hàm:**
  - `KafkaSink`: gửi tới Kafka (`acks=all`, `retries=5`, `linger_ms=5`), đếm lỗi qua callback.
  - `JsonlSink`: ghi file JSONL, cùng giao diện `send/close`.
  - `stream_messages`: vòng lặp nghỉ rồi gửi, trả thống kê. Nhận `sleep` và `rng` qua tham số, nên unit test truyền hàm giả vào, không phải chờ thật.
  - `main`: đọc tham số và ghép mọi thứ lại.
- **Tham số dòng lệnh:** `--csv --sink --output --bootstrap-servers --topic --min-interval --max-interval --max-records --start-row --seed --stats-out`.
- **Cần quan tâm:**
  - `send` là bất đồng bộ, nên lỗi có thể chỉ hiện ra lúc `flush()`. Broker tắt giữa chừng thì `close()` ném `KafkaTimeoutError: Timeout waiting for future` sau 60 s.
  - Hai DeprecationWarning về `key_serializer`/`value_serializer` đến từ kafka-python 3.x, không ảnh hưởng kết quả.
  - Lab 3 dùng `confluent-kafka`, dự án dùng `kafka-python`. Cả hai nói cùng giao thức Kafka.

### 7.8 `scripts/start_kafka_local.ps1` 🆕
Xem mục 2. **Input:** KAFKA_HOME, JDK 17, `server.properties`, `-Topic`, `-Partitions`. **Output:** broker chạy ở 9092/9093 và topic sẵn sàng.

### 7.9 `scripts/start_kafka.ps1` và `docker-compose.yml`
Phương án Docker (mục 2). Trong `docker-compose.yml` có `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`, nên topic phải được tạo tường minh, gõ sai tên topic sẽ báo lỗi chứ không tự tạo topic rác. Service `airflow` thuộc TV3.

### 7.10 `scripts/env.ps1`
- Dot-source ở đầu các script PowerShell: chuyển thư mục về gốc repo, đặt `SPARK_JAVA_HOME`, `HADOOP_HOME`, `PYSPARK_PYTHON`.
- **Cần quan tâm:** giá trị mặc định `SPARK_JAVA_HOME = C:\Program Files\Eclipse Adoptium\jdk-17.0.20.101-hotspot` **không tồn tại trên máy này**. JDK 17 thật nằm ở `C:\Users\Lenovo\AppData\Local\Programs\Eclipse Adoptium\jdk-17.0.21.9-hotspot`. Kafka không bị ảnh hưởng vì dùng `JAVA_HOME`, nhưng Spark thì có.

### 7.11 `scripts/kafka_sample_test.py` 🆕
Xem mục 6. Gọi lại `producer.main()` (không viết lại logic gửi), nên kiểm thử đúng code sẽ chạy thật.

### 7.12 `tests/unit/test_ingestion.py`
| Test | Kiểm tra |
|---|---|
| `test_iter_messages_maps_fields` | dòng CSV → đúng tên trường, giá trị, `txn_id` |
| `test_iter_messages_start_and_limit` | `start_row`, `max_records` |
| `test_missing_column_fails_fast` | thiếu cột → `SourceSchemaError` |
| `test_extra_columns_flagged` | thừa cột → `_extra_fields` |
| `test_interval_within_bounds` | mọi khoảng nghỉ ∈ [min, max] (dùng `ListSink` và `sleep` giả) |
| `test_zero_interval_and_validation` | khoảng nghỉ 0 thì không gọi `sleep`; `min > max` → `ValueError` |

Không cần Kafka, chạy trong vài giây.

### 7.13 `tests/integration/test_services.py` (sửa 🆕)
- `test_kafka_produce_consume`: tạo topic tạm `cc-test-<uuid>`, gửi 5 message qua `KafkaSink`, consumer đọc lại và so key và nội dung. Tự **SKIP** nếu cổng 9092 đóng.
- **Đã sửa:** trên Windows (`os.name == "nt"`) không xóa topic tạm, vì xóa topic làm broker tự tắt. Hệ quả là trên máy sẽ tích dần các topic `cc-test-*`. Dữ liệu này vô hại, nhưng không được xóa bằng `kafka-topics --delete`.

### 7.14 `data/samples/sample_20.csv` 🆕
Header + 20 dòng đầu của file gốc, giữ nguyên định dạng. Có 3 thành phố (La Verne, Monterey Park, Mira Loma) và 1 giao dịch `ONLINE`.

### 7.15 `deliverables/evidence/kafka_local/` 🆕
| File | Sinh bởi | Nội dung |
|---|---|---|
| `sample20_test.json` | `kafka_sample_test.py` | Biên bản 20 message |
| `sample20_test_producer.json` | `kafka_sample_test.py` (qua `--stats-out`) | Thống kê producer |
| `pytest_kafka.txt` | pytest | 7 passed |
| `producer_full_replay.json` | producer, topic `cc-full-replay` | 19.963 message, 0 lỗi |
| `full_replay_offsets.txt` | `kafka-get-offsets.bat` | `cc-full-replay:0:19963` |
| `topics_list.txt` | `kafka-topics.bat --list` | Danh sách topic |

### 7.16 `scripts/report/build_kafka_report.js` 🆕
- **Input:** các file minh chứng ở trên, cùng `spark_*_batches.jsonl`, `kafka_producer_realtime.json`, `reconciliation.json` (27/11) và `assets/architecture.png`.
- **Output:** `deliverables/report/Bao_cao_Kafka_TV1_Vo_Ngoc_Tien.docx`.
- **Cơ chế:** đọc số liệu trực tiếp từ JSON (không gõ tay), dựng DOCX bằng thư viện `docx` (npm), cùng phong cách với `build_report.js` của nhóm. Chạy lại kiểm thử rồi build lại là báo cáo tự cập nhật số liệu.
- Lệnh: `cd scripts/report; npm install; node build_kafka_report.js ../..`, rồi `render_docx.ps1` để Word cập nhật mục lục.

---

## 8. Sự cố khi chạy Kafka trên Windows

| # | Dấu hiệu | Nguyên nhân | Xử lý |
|---|---|---|---|
| 1 | `'ons' is not recognized as an internal or external command` lặp lại nhiều lần | File `.bat` có xuống dòng kiểu Unix (LF) | Đã đổi 36 file sang CRLF; bản gốc ở `bin\windows_backup_LF` |
| 2 | `main ERROR Reconfiguration failed: No configuration found` | Đường dẫn log4j2 dùng `\` | Script đặt `KAFKA_LOG4J_OPTS` với `file:///C:/...` |
| 3 | Cửa sổ cmd mở nhưng không có tiến trình Java | `cmd /k` bỏ dấu ngoặc kép | Script dùng đường dẫn tương đối |
| 4 | ~20 s sau khi khởi động, broker tắt: `ERROR Shutdown broker because all log dirs in ... have failed`, trước đó là `Error while deleting segments` | Retention xóa segment quá hạn (topic Lab 3), Windows không cho đổi tên/xóa file đang mở (KAFKA-1194) | `--override log.retention.ms=-1`; với lỗi tương tự từ bộ nén `__consumer_offsets` (`Failed to clean up log`): `--override log.cleaner.enable=false` |
| 5 | Broker tắt ngay sau khi xóa topic; lần khởi động sau: `AccessDeniedException ... -stray` | Cùng lỗi KAFKA-1194 | Không xóa topic trên Windows. Nếu lỡ xóa: dừng broker, xóa tay thư mục `logs\<topic>-<partition>`, khởi động lại |

Cách tra nhanh khi Kafka "tự chết": mở `C:\Kafka\kafka_2.13-4.3.1\logs\server.log`, tìm `ERROR` và `Shutdown broker`.

Ngoài ra, `scripts/run_full_stack.ps1` và `scripts/demo_realtime.ps1` **vẫn gọi Docker** (`docker exec cc-kafka ...`). Muốn chạy chúng với Kafka trên máy thì phải sửa phần gọi Kafka.

---

## 9. Bảng lệnh nhanh

```powershell
# Khởi động Kafka + tạo topic
powershell -ExecutionPolicy Bypass -File scripts\start_kafka_local.ps1

# Gửi dữ liệu
python -m src.ingestion.producer --sink kafka                                      # 1–5 s/giao dịch
python -m src.ingestion.producer --sink kafka --max-records 10 --seed 7            # demo ngắn
python -m src.ingestion.producer --sink kafka --min-interval 0 --max-interval 0    # phát lại nhanh

# Xem topic và message (đặt biến cho gọn)
$K = "C:\Kafka\kafka_2.13-4.3.1\bin\windows"
& "$K\kafka-topics.bat" --bootstrap-server localhost:9092 --list
& "$K\kafka-topics.bat" --bootstrap-server localhost:9092 --describe --topic credit-card-transactions
& "$K\kafka-get-offsets.bat" --bootstrap-server localhost:9092 --topic credit-card-transactions
& "$K\kafka-console-consumer.bat" --bootstrap-server localhost:9092 --topic credit-card-transactions `
    --from-beginning --property print.key=true --property print.timestamp=true

# Kiểm thử
python -m pytest tests/unit/test_ingestion.py tests/integration/test_services.py::test_kafka_produce_consume -v
python scripts/kafka_sample_test.py

# Dừng Kafka: đóng cửa sổ "Kafka broker", hoặc
& "$K\kafka-server-stop.bat"
```

---

## 10. Câu hỏi vấn đáp có thể gặp

**Vì sao không khởi động ZooKeeper như hướng dẫn Lab 3?**
Kafka 4.0 trở đi đã bỏ hẳn ZooKeeper. Metadata do chính Kafka quản lý bằng giao thức Raft (KRaft): `process.roles=broker,controller` cho một node vừa là broker vừa là controller. Thư mục `bin\windows` không còn `zookeeper-server-start.bat`.

**Vì sao key là `txn_id`, và vì sao `txn_id` phải xác định?**
Key giúp nhận diện giao dịch. Khi có nhiều partition, key còn quyết định partition (cùng key thì cùng partition). `txn_id` được dựng từ user, card và số dòng, nên phát lại file thì ra đúng khóa cũ. Spark và bước thống kê dựa vào đó để khử trùng, không đếm đôi.

**`acks=all` nghĩa là gì?**
Producer chỉ coi là gửi thành công khi mọi replica đồng bộ (ISR) đã ghi message. Với 1 broker thì ISR chỉ có leader. Kết hợp với `retries=5` cho đảm bảo at-least-once: không mất message, nhưng có thể trùng. Trùng thì khử bằng `txn_id`.

**Vì sao producer không lọc fraud hay đổi tiền luôn?**
Để tách trách nhiệm. Kafka giữ dữ liệu gốc, nên có thể phát lại hoặc xử lý lại theo quy tắc mới mà không phải gửi lại. Mọi quy tắc nghiệp vụ nằm một chỗ là Spark (TV2).

**Làm sao chứng minh message gửi cách nhau 1–5 giây?**
`kafka_sample_test.py` đo khoảng cách bằng timestamp **do broker ghi** cho từng message: 1,417–4,983 s trên 19 khoảng, kèm file JSON chi tiết. Code dùng `random.uniform(1, 5)`, có unit test kiểm tra biên.

**Offset là gì? Spark biết đọc tiếp từ đâu bằng cách nào?**
Offset là số thứ tự của message trong partition. Spark ghi khoảng offset của mỗi batch vào checkpoint (`offsets/`, `commits/`). Khi chạy lại, nó tiếp tục từ batch đã commit, không dựa vào consumer group của Kafka.

**Spark chết giữa chừng thì sao?**
Batch chưa commit được làm lại với đúng khoảng offset cũ, nên không mất dữ liệu. Có thể ghi trùng một batch (at-least-once), và khử trùng bằng `txn_id`.

**Vì sao chỉ dùng 1 partition?**
Dữ liệu là của một người dùng, tốc độ 1 giao dịch mỗi 1–5 giây, nên một partition dư sức. Một partition còn bảo toàn tuyệt đối thứ tự giao dịch. Muốn mở rộng thì tăng partition, lấy key theo thẻ để giữ thứ tự trong từng thẻ, và thêm broker để có replication.

**Đọc message rồi thì message có mất khỏi Kafka không?**
Không. Kafka giữ message theo retention chứ không theo việc đã đọc hay chưa. Nhờ đó Spark, console consumer và script kiểm thử đọc cùng một topic độc lập với nhau.

**Vì sao phải tắt retention trên máy?**
Trên Windows, Kafka không đổi tên hay xóa được file segment đang mở (lỗi đã biết KAFKA-1194), nên coi thư mục log là hỏng và tự tắt. Tắt retention chỉ áp dụng cho phiên chạy và hợp với môi trường học tập. Môi trường thật thì chạy Kafka trên Linux.

**Kafka Docker và Kafka cài trên máy khác nhau thế nào với code?**
Không khác gì: cả hai đều ở `localhost:9092`, đều là KRaft. Khác biệt duy nhất là cách khởi động (`start_kafka.ps1` hay `start_kafka_local.ps1`) và phiên bản (3.9.1 so với 4.3.1).
