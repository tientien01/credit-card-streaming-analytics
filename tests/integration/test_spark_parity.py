"""Spark normalize_df phải cho cùng status/reject_reason/giá trị như transform Python (nguồn chân lý)."""
import json
import os

import pytest

from src.processing.transform import normalize_message

pyspark = pytest.importorskip("pyspark")
pytestmark = pytest.mark.skipif(os.environ.get("SKIP_SPARK") == "1", reason="SKIP_SPARK=1")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = SparkSession.builder.master("local[1]").appName("parity").config("spark.sql.session.timeZone", "UTC") \
        .config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def test_parity(spark, make_msg):
    from pyspark.sql import functions as F

    from src.processing.spark_streaming import message_schema, normalize_df

    msgs = [make_msg(txn_id=f"T{i}", **o) for i, o in enumerate([
        {}, {"is_fraud": "Yes"}, {"amount": "$-473.00"}, {"amount": "abc"}, {"month": "13"},
        {"day": "30", "month": "2"}, {"time": "25:00"}, {"time": "6h"}, {"merchant_name": ""},
        {"is_fraud": "?"}, {"user": "x"}, {"_extra_fields": 1}, {"errors": "Bad PIN"}, {"time": "6:05"},
        {"zip": ""}, {"amount": "12"},
    ])]
    raws = [json.dumps(m) for m in msgs] + ["{not json"]
    df = spark.createDataFrame([(r,) for r in raws], "raw string").withColumn(
        "m", F.from_json("raw", message_schema(), {"mode": "PERMISSIVE"}))
    norm = normalize_df(df)
    from src.common.schema import PROCESSED_COLUMNS

    added_in_batch = {"fx_rate", "fx_source", "fx_rate_at", "amount_vnd", "processed_at"}
    assert set(PROCESSED_COLUMNS) - added_in_batch <= set(norm.columns)
    rows = {r["raw"]: r.asDict() for r in norm.collect()}

    for raw, msg in zip(raws, msgs):
        py_status, py_rec = normalize_message(msg, 1.0, "manual", "t", "t")
        sp = rows[raw]
        assert sp["status"] == py_status, (msg, sp["reject_reason"])
        if py_status == "rejected":
            assert sp["reject_reason"].split(":")[0] == py_rec["reject_reason"].split(":")[0]
        else:
            for k in ("txn_date", "txn_time", "txn_date_iso", "amount_usd", "zip", "has_error", "is_refund",
                      "is_fraud", "weekday", "user_id", "card_id", "card_key", "merchant_city", "txn_timestamp",
                      "year", "month", "day", "hour", "mcc", "use_chip", "errors", "txn_id"):
                assert sp[k] == py_rec[k], (k, sp[k], py_rec[k])
    assert rows["{not json"]["status"] == "rejected"
    assert rows["{not json"]["reject_reason"] == "malformed_json"
