"""PySpark analytics: đọc processed/valid trên HDFS, tổng hợp theo merchant/ngày/tháng/năm, ghi CSV lên HDFS.

    python -m src.analytics.spark_aggregate                # đọc/ghi hdfs://localhost:9000/credit_card_analytics
Kết quả: <root>/exports_spark/<bảng>/part-*.csv (1 file/bảng) + bản sao local data/exports/spark/<bảng>.csv.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys

import pandas as pd

from src.common.config import load_config, resolve_path

log = logging.getLogger("spark_aggregate")


def aggregate(spark, valid_path: str):
    from pyspark.sql import functions as F

    df = (spark.read.option("header", "true").option("inferSchema", "false").csv(valid_path)
          .withColumn("amount_usd", F.col("amount_usd").cast("double"))
          .withColumn("amount_vnd", F.col("amount_vnd").cast("long"))
          .withColumn("year", F.col("year").cast("int"))
          .withColumn("month", F.col("month").cast("int"))
          .withColumn("day", F.col("day").cast("int"))
          .filter(F.lower(F.col("is_fraud")) != "true")
          .dropDuplicates(["txn_id"]))
    measures = [F.count("txn_id").alias("txn_count"),
                F.round(F.sum("amount_usd"), 2).alias("total_amount_usd"),
                F.sum("amount_vnd").alias("total_amount_vnd")]
    return df, {
        "agg_by_merchant": df.groupBy("merchant_name").agg(*measures).orderBy(F.desc("total_amount_usd")),
        "agg_by_day": df.groupBy("txn_date_iso", "txn_date", "year", "month", "day").agg(*measures)
                        .orderBy("txn_date_iso"),
        "agg_by_month": df.groupBy("year", "month").agg(*measures).orderBy("year", "month"),
        "agg_by_year": df.groupBy("year").agg(*measures).orderBy("year"),
    }


def main(argv: list[str] | None = None) -> dict:
    cfg = load_config()
    s = cfg["storage"]
    root_default = f"{s['hdfs_uri'].rstrip('/')}{s['hdfs_root']}"
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", default=root_default)
    p.add_argument("--local-copy", default="data/exports/spark")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        stream=sys.stdout)
    from pyspark.sql import SparkSession

    # Worker và driver phải cùng một Python: ghi đè PYSPARK_PYTHON toàn máy (bài lab hay đặt sang Python khác).
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    # Dùng jar đi kèm PySpark cài bằng pip; SPARK_HOME trỏ bản Spark khác phiên bản gây lỗi JavaPackage.
    os.environ.pop("SPARK_HOME", None)
    spark = (SparkSession.builder.appName("cc-analytics").master(os.environ.get("SPARK_MASTER", "local[2]"))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "127.0.0.1"))
             .config("spark.driver.bindAddress", os.environ.get("SPARK_DRIVER_BIND", "127.0.0.1"))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    df, tables = aggregate(spark, f"{args.root}/{s['layout']['valid']}")
    total = df.agg({"amount_usd": "sum", "txn_id": "count"}).collect()[0]
    result = {"valid_txn_count": total["count(txn_id)"], "valid_amount_usd": round(total["sum(amount_usd)"], 2),
              "tables": {}}
    local_dir = resolve_path(args.local_copy)
    local_dir.mkdir(parents=True, exist_ok=True)
    for name, t in tables.items():
        t = t.cache()
        t.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{args.root}/exports_spark/{name}")
        # Kết quả đã tổng hợp nhỏ. Spark 3.5.9 toPandas cần distutils, đã bị gỡ khỏi Python 3.12.
        pdf = pd.DataFrame.from_records(t.collect(), columns=t.columns)
        pdf.to_csv(local_dir / f"{name}.csv", index=False, encoding="utf-8-sig")
        result["tables"][name] = {"rows": len(pdf), "txn_count_sum": int(pdf["txn_count"].sum()),
                                  "hdfs_path": f"{args.root}/exports_spark/{name}"}
    log.info("Spark analytics: %s", json.dumps(result, ensure_ascii=False))
    (local_dir / "spark_manifest.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    spark.stop()
    return result


if __name__ == "__main__":
    main()
