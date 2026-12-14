"""Spark normalize_df phải cho cùng status/reject_reason/giá trị như transform Python (nguồn chân lý)."""
import csv
import json
import os
from types import SimpleNamespace

import pytest

from src.processing.transform import normalize_message

pyspark = pytest.importorskip("pyspark")
pytestmark = pytest.mark.skipif(os.environ.get("SKIP_SPARK") == "1", reason="SKIP_SPARK=1")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[1]").appName("parity")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.ansi.enabled", "true")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def test_parity(spark, make_msg):
    from src.processing.spark_streaming import SPARK_VERSION, normalize_df, parse_messages

    assert pyspark.__version__ == spark.version == SPARK_VERSION

    msgs = [make_msg(txn_id=f"T{i}", **o) for i, o in enumerate([
        {}, {"is_fraud": "Yes"}, {"amount": "$-473.00"}, {"amount": "abc"}, {"month": "13"},
        {"day": "30", "month": "2"}, {"time": "25:00"}, {"time": "6h"}, {"merchant_name": ""},
        {"is_fraud": "?"}, {"user": "x"}, {"_extra_fields": 1}, {"errors": "Bad PIN"}, {"time": "6:05"},
        {"zip": ""}, {"amount": "12"},
        {"user": "0.0", "card": "1.00", "year": "2002.0", "month": "9.0", "day": "1.0", "time": "6:05:09"},
    ])]
    bad_json = ['{not json', '{"txn_id":"partial","amount":', '[]', '{"source_row":"not an integer"}']
    raws = [json.dumps(m) for m in msgs] + bad_json + ["{}"]
    df = spark.createDataFrame([(r,) for r in raws], "raw string")
    norm = normalize_df(parse_messages(df))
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
    for raw in bad_json:
        assert rows[raw]["status"] == "rejected"
        assert rows[raw]["reject_reason"] == "malformed_json", raw
    assert rows["{}"]["status"] == "rejected"
    assert rows["{}"]["reject_reason"].startswith("missing_fields:")


def test_rejected_csv_preserves_raw_json(spark, tmp_path):
    from src.processing.fx import FxQuote
    from src.processing.spark_streaming import build_batch_writer, normalize_df, parse_messages

    raw = '  {"txn_id": "partial", "amount": '
    source = spark.createDataFrame([(raw,)], "raw string")
    fx = SimpleNamespace(get_quote=lambda: FxQuote(25000, "manual", "2026-12-09T00:00:00Z"))
    write_batch, _ = build_batch_writer(tmp_path.as_uri(), {"rejected": "rejected"}, fx, None)
    write_batch(normalize_df(parse_messages(source)), 0)

    output = next((tmp_path / "rejected").glob("part-*.csv"))
    with output.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 1
    assert rows[0]["reject_reason"] == "malformed_json"
    assert rows[0]["raw_json"] == raw
