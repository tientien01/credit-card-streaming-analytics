"""Spark Structured Streaming: Kafka -> kiểm tra/chuẩn hóa -> quy đổi VND -> ghi CSV lên HDFS (hoặc local).

Chạy (Windows, xem scripts/run_spark_stream.ps1 để đặt JAVA_HOME/HADOOP_HOME):
    python -m src.processing.spark_streaming --available-now          # xử lý hết dữ liệu đang có rồi dừng
    python -m src.processing.spark_streaming --timeout-sec 120        # chạy liên tục trong 120 giây
Kết quả: <output-root>/processed/{valid,fraud,rejected}/part-*.csv, cùng schema với local_processor.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone

from src.common.config import load_config, resolve_path
from src.common.schema import PROCESSED_COLUMNS, REJECTED_COLUMNS, REQUIRED_MESSAGE_FIELDS, SOURCE_TO_MESSAGE
from src.processing.fx import FxRateProvider

log = logging.getLogger("spark_streaming")

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:{version}"
INT_RE = r"^-?[0-9]+(\.0+)?$"
TIME_RE = r"^([0-9]{1,2}):([0-9]{2})(:([0-9]{2}))?$"
AMOUNT_RE = r"^\s*(-)?\s*\$?\s*(-)?\s*([0-9]+(\.[0-9]+)?)\s*$"


def message_schema():
    from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

    fields = [StructField("schema_version", StringType()), StructField("txn_id", StringType()),
              StructField("source_row", LongType())]
    fields += [StructField(f, StringType()) for f in SOURCE_TO_MESSAGE.values()]
    fields += [StructField("produced_at", StringType()), StructField("_extra_fields", IntegerType())]
    return StructType(fields)


def normalize_df(parsed):
    """parsed: DataFrame với cột `m` (struct message, null nếu JSON hỏng) và `raw` (chuỗi gốc).
    Trả về DataFrame có cột status + các cột đã chuẩn hóa (chưa có tỷ giá)."""
    from pyspark.sql import functions as F

    m = lambda c: F.col(f"m.{c}")  # noqa: E731
    blank = lambda c: F.coalesce(F.trim(m(c)), F.lit("")) == ""  # noqa: E731
    missing = F.concat_ws(",", *[F.when(blank(f), F.lit(f)) for f in REQUIRED_MESSAGE_FIELDS])
    bad_int = lambda c: ~F.trim(m(c)).rlike(INT_RE)  # noqa: E731
    time_s = F.trim(m("time"))
    hh = F.regexp_extract(time_s, TIME_RE, 1)
    mi = F.regexp_extract(time_s, TIME_RE, 2)
    ss = F.when(F.regexp_extract(time_s, TIME_RE, 4) == "", "0").otherwise(F.regexp_extract(time_s, TIME_RE, 4))
    ts_str = F.concat_ws(" ", F.concat_ws("-", F.trim(m("year")).try_cast("double").try_cast("int").try_cast("string"),
                                          F.trim(m("month")).try_cast("double").try_cast("int").try_cast("string"),
                                          F.trim(m("day")).try_cast("double").try_cast("int").try_cast("string")),
                         F.concat_ws(":", hh, mi, ss))
    ts = F.try_to_timestamp(ts_str, F.lit("y-M-d H:m:s"))
    amt = F.trim(m("amount"))
    amt_num = F.regexp_extract(amt, AMOUNT_RE, 3)
    amt_neg = (F.regexp_extract(amt, AMOUNT_RE, 1) != "") | (F.regexp_extract(amt, AMOUNT_RE, 2) != "")
    fraud_raw = F.lower(F.trim(m("is_fraud")))
    fraud_true = fraud_raw.isin("yes", "y", "true", "1")
    fraud_false = fraud_raw.isin("no", "n", "false", "0")

    # from_json PERMISSIVE trả struct toàn NULL (không phải NULL) với JSON hỏng -> kiểm tra bằng try_parse_json
    reason = (F.when(F.col("m").isNull() | F.try_parse_json(F.col("raw")).isNull(), F.lit("malformed_json"))
              .when(F.coalesce(m("_extra_fields"), F.lit(0)) > 0, F.lit("column_count_mismatch"))
              .when(missing != "", F.concat(F.lit("missing_fields:"), missing))
              .when(bad_int("user"), F.lit("invalid_user"))
              .when(bad_int("card"), F.lit("invalid_card"))
              .when(bad_int("year"), F.lit("invalid_year"))
              .when(bad_int("month"), F.lit("invalid_month"))
              .when(bad_int("day"), F.lit("invalid_day"))
              .when(~time_s.rlike(TIME_RE), F.lit("invalid_time"))
              .when(ts.isNull(), F.lit("invalid_datetime"))
              .when(~amt.rlike(AMOUNT_RE), F.lit("invalid_amount"))
              .when(~(fraud_true | fraud_false), F.lit("invalid_fraud_flag")))

    amount_usd = F.round(F.when(amt_neg, -amt_num.try_cast("double")).otherwise(amt_num.try_cast("double")), 2)
    zip_s = F.regexp_replace(F.trim(F.coalesce(m("zip"), F.lit(""))), r"\.0$", "")
    errors = F.trim(F.coalesce(m("errors"), F.lit("")))
    return parsed.select(
        F.col("raw"),
        F.when(reason.isNotNull(), F.lit("rejected")).when(fraud_true, F.lit("fraud")).otherwise(F.lit("valid"))
        .alias("status"),
        reason.alias("reject_reason"),
        m("txn_id").alias("txn_id"),
        m("source_row").alias("source_row"),
        F.trim(m("user")).try_cast("double").try_cast("int").alias("user_id"),
        F.trim(m("card")).try_cast("double").try_cast("int").alias("card_id"),
        F.concat_ws("-", F.trim(m("user")).try_cast("double").try_cast("int"),
                    F.trim(m("card")).try_cast("double").try_cast("int")).alias("card_key"),
        F.date_format(ts, "dd/MM/yyyy").alias("txn_date"),
        F.date_format(ts, "HH:mm:ss").alias("txn_time"),
        F.date_format(ts, "yyyy-MM-dd").alias("txn_date_iso"),
        F.date_format(ts, "yyyy-MM-dd HH:mm:ss").alias("txn_timestamp"),
        F.year(ts).alias("year"), F.month(ts).alias("month"), F.dayofmonth(ts).alias("day"),
        F.hour(ts).alias("hour"), F.date_format(ts, "EEE").alias("weekday"),
        F.trim(m("merchant_name")).alias("merchant_name"),
        F.trim(F.coalesce(m("merchant_city"), F.lit(""))).alias("merchant_city"),
        F.trim(F.coalesce(m("merchant_state"), F.lit(""))).alias("merchant_state"),
        F.when(zip_s.rlike("^[0-9]+$"), F.lpad(zip_s, 5, "0")).otherwise(zip_s).alias("zip"),
        F.trim(F.coalesce(m("mcc"), F.lit(""))).alias("mcc"),
        F.trim(F.coalesce(m("use_chip"), F.lit(""))).alias("use_chip"),
        errors.alias("errors"),
        (errors != "").alias("has_error"),
        (amount_usd < 0).alias("is_refund"),
        fraud_true.alias("is_fraud"),
        amount_usd.alias("amount_usd"),
    )


def build_batch_writer(output_root: str, layout: dict, fx: FxRateProvider, metrics_path: str | None):
    from pyspark.sql import functions as F

    totals = {"input": 0, "valid": 0, "fraud": 0, "rejected": 0, "duplicate_in_batch": 0, "batches": 0}

    def write_batch(batch_df, batch_id: int) -> None:
        quote = fx.get_quote()
        processed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        df = batch_df.persist()
        n_in = df.count()
        if n_in == 0:
            df.unpersist()
            return
        deduped = df.dropDuplicates(["txn_id"]) if "txn_id" in df.columns else df
        enriched = (deduped
                    .withColumn("fx_rate", F.lit(float(quote.rate)))
                    .withColumn("fx_source", F.lit(quote.source))
                    .withColumn("fx_rate_at", F.lit(quote.fetched_at))
                    .withColumn("amount_vnd", F.round(F.col("amount_usd") * F.lit(float(quote.rate))).cast("long"))
                    .withColumn("processed_at", F.lit(processed_at))).persist()
        counts = {r["status"]: r["count"] for r in enriched.groupBy("status").count().collect()}
        # escape='"' -> dấu nháy được nhân đôi theo RFC 4180 (mặc định Spark dùng \" làm pandas/Power BI đọc lệch cột)
        opts = {"header": "true", "emptyValue": "", "nullValue": "", "escape": '"'}
        for status in ("valid", "fraud"):
            if counts.get(status):
                (enriched.filter(F.col("status") == status).select(*PROCESSED_COLUMNS).coalesce(1)
                 .write.mode("append").options(**opts).csv(f"{output_root}/{layout[status]}"))
        if counts.get("rejected"):
            (enriched.filter(F.col("status") == "rejected")
             .select("txn_id", "source_row", "reject_reason", F.col("raw").alias("raw_json"), "processed_at")
             .select(*REJECTED_COLUMNS).coalesce(1)
             .write.mode("append").options(**opts).csv(f"{output_root}/{layout['rejected']}"))
        n_dedup = sum(counts.values())
        totals["input"] += n_in
        totals["duplicate_in_batch"] += n_in - n_dedup
        totals["batches"] += 1
        for k in ("valid", "fraud", "rejected"):
            totals[k] += counts.get(k, 0)
        entry = {"batch_id": batch_id, "input": n_in, **{k: counts.get(k, 0) for k in ("valid", "fraud", "rejected")},
                 "fx_rate": quote.rate, "fx_source": quote.source, "processed_at": processed_at,
                 "cumulative": dict(totals)}
        log.info("micro-batch %s", entry)
        if metrics_path:
            with open(metrics_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
        enriched.unpersist()
        df.unpersist()

    return write_batch, totals


KAFKA_JAR_PREFIXES = ("org.apache.spark_spark-sql-kafka-0-10", "org.apache.spark_spark-token-provider-kafka-0-10",
                      "org.apache.kafka_kafka-clients", "org.apache.commons_commons-pool2",
                      "org.scala-lang.modules_scala-parallel-collections")


def find_local_kafka_jars(version: str) -> list[str] | None:
    """Tìm jar connector Kafka trong cache Ivy (đã tải ở lần chạy trước) hoặc SPARK_KAFKA_JARS_DIR.

    Đưa jar thẳng vào classpath driver thay vì spark.jars.packages: ở local mode trên Windows, executor tải jar
    qua file server RPC của driver và đã bị treo vô thời hạn (NettyRpcEnv$FileDownloadChannel.read)."""
    from pathlib import Path

    dirs = [os.environ.get("SPARK_KAFKA_JARS_DIR")] + [str(p / "jars") for p in Path.home().glob(".ivy2*")]
    for d in filter(None, dirs):
        p = Path(d)
        if not p.is_dir():
            continue
        found = []
        for prefix in KAFKA_JAR_PREFIXES:
            cands = sorted(p.glob(f"{prefix}*.jar"))
            if prefix.startswith("org.apache.spark_"):
                cands = [c for c in cands if c.name.endswith(f"-{version}.jar")]
            if not cands:
                break
            found.append(str(cands[-1]))
        else:
            return found
    return None


def build_spark(app_name: str = "cc-streaming"):
    from pyspark.sql import SparkSession
    import pyspark

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # tránh alias "python" của Windows Store
    builder = SparkSession.builder.appName(app_name).master(os.environ.get("SPARK_MASTER", "local[2]"))
    jars = None if os.environ.get("SPARK_USE_PACKAGES") == "1" else find_local_kafka_jars(pyspark.__version__)
    if jars:
        log.info("Dùng jar Kafka connector local: %s", [os.path.basename(j) for j in jars])
        builder = builder.config("spark.driver.extraClassPath", os.pathsep.join(jars))
    else:
        log.info("Tải Kafka connector qua spark.jars.packages")
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE.format(version=pyspark.__version__))
    return (builder
            .config("spark.sql.shuffle.partitions", "4")
            # Dùng IP loopback thay vì hostname máy: trên máy dev hostname (*.mshome.net) phân giải chậm/treo,
            # làm driver kẹt khi tải jar Kafka connector qua file server nội bộ.
            .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "127.0.0.1"))
            .config("spark.driver.bindAddress", os.environ.get("SPARK_DRIVER_BIND", "127.0.0.1"))
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def main(argv: list[str] | None = None) -> dict:
    cfg = load_config()
    s = cfg["storage"]
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap-servers", default=cfg["kafka"]["bootstrap_servers"])
    p.add_argument("--topic", default=cfg["kafka"]["topic"])
    p.add_argument("--output-root", default=f"{s['hdfs_uri'].rstrip('/')}{s['hdfs_root']}")
    p.add_argument("--checkpoint", default=None, help="mặc định <output-root>/_checkpoints/spark_stream")
    p.add_argument("--starting-offsets", default="earliest")
    p.add_argument("--trigger-sec", type=int, default=cfg["processing"]["spark_trigger_sec"])
    p.add_argument("--available-now", action="store_true", help="xử lý dữ liệu sẵn có rồi dừng")
    p.add_argument("--timeout-sec", type=int, default=None, help="dừng query sau N giây (chế độ liên tục)")
    p.add_argument("--max-offsets-per-trigger", type=int, default=5000)
    p.add_argument("--metrics-out", default="deliverables/evidence/spark_stream_batches.jsonl")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        stream=sys.stdout)

    from pyspark.sql import functions as F

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    metrics_path = str(resolve_path(args.metrics_out)) if args.metrics_out else None
    if metrics_path:
        os.makedirs(os.path.dirname(metrics_path), exist_ok=True)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap_servers)
           .option("subscribe", args.topic)
           .option("startingOffsets", args.starting_offsets)
           .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
           .option("failOnDataLoss", "false")
           .load())
    parsed = (raw.select(F.col("value").cast("string").alias("raw"))
              .withColumn("m", F.from_json("raw", message_schema(), {"mode": "PERMISSIVE"})))
    normalized = normalize_df(parsed)

    fx = FxRateProvider(cfg["fx"])
    writer, totals = build_batch_writer(args.output_root, s["layout"], fx, metrics_path)
    checkpoint = args.checkpoint or f"{args.output_root}/_checkpoints/spark_stream"
    q = normalized.writeStream.foreachBatch(writer).option("checkpointLocation", checkpoint)
    q = q.trigger(availableNow=True) if args.available_now else q.trigger(processingTime=f"{args.trigger_sec} seconds")
    query = q.start()
    log.info("Query đã chạy: id=%s checkpoint=%s output=%s", query.id, checkpoint, args.output_root)
    if args.available_now:
        query.awaitTermination()
    else:
        query.awaitTermination(args.timeout_sec) if args.timeout_sec else query.awaitTermination()
        if query.isActive:
            query.stop()
    result = {"output_root": args.output_root, "checkpoint": checkpoint, **totals,
              "fx_quote": fx.get_quote().to_dict() if totals["batches"] else None}
    log.info("Tổng kết Spark streaming: %s", json.dumps(result, ensure_ascii=False))
    spark.stop()
    return result


if __name__ == "__main__":
    main()
