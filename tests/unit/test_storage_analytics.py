import pandas as pd

from src.analytics.aggregate import build_aggregates, load_processed, reconcile
from src.common.schema import PROCESSED_COLUMNS
from src.processing.fx import FxQuote, FxRateProvider
from src.processing.local_processor import process_stream
from src.storage.adapters import HdfsStorage, LocalStorage, records_to_csv_bytes

LAYOUT = {"valid": "processed/valid", "fraud": "processed/fraud", "rejected": "processed/rejected",
          "exports": "exports"}


def fixed_fx(rate=25000.0):
    p = FxRateProvider({"cache_ttl_sec": float("inf")})
    p._quote, p._ts = FxQuote(rate, "manual", "2026-01-01T00:00:00+00:00"), 0.0
    p._clock = lambda: 0.0
    return p


def test_local_storage_roundtrip(tmp_path):
    st = LocalStorage(tmp_path)
    st.write_bytes("a/b/part-1.csv", b"x,y\n1,2\n")
    st.write_bytes("a/b/_SUCCESS", b"")
    assert st.read_bytes("a/b/part-1.csv") == b"x,y\n1,2\n"
    assert st.list_files("a/b", ".csv") == ["a/b/part-1.csv"]
    assert st.list_files("missing") == []


def test_csv_bool_lowercase():
    data = records_to_csv_bytes([{"a": True, "b": False, "c": None}], ["a", "b", "c"]).decode()
    assert data.splitlines()[1] == "true,false,"


def test_hdfs_redirect_rewrite():
    st = HdfsStorage("http://localhost:9870/webhdfs/v1", "/root", user="u", datanode_host="host.docker.internal")
    fixed = st._fix_redirect("http://MYPC.mshome.net:9864/webhdfs/v1/root/x?op=OPEN")
    assert fixed == "http://host.docker.internal:9864/webhdfs/v1/root/x?op=OPEN"
    assert st.uri("processed/valid") == "/root/processed/valid"


def test_process_then_aggregate_excludes_fraud_and_dedupes(tmp_path, make_msg):
    msgs = [
        make_msg(txn_id="A", amount="$100.00", merchant_name="M1"),
        make_msg(txn_id="A", amount="$100.00", merchant_name="M1"),            # trùng -> bỏ
        make_msg(txn_id="B", amount="$50.00", merchant_name="M2", day="2"),
        make_msg(txn_id="C", amount="$-10.00", merchant_name="M1", year="2003"),  # hoàn tiền
        make_msg(txn_id="D", amount="$999.00", merchant_name="M1", is_fraud="Yes"),  # fraud
        make_msg(txn_id="E", amount="oops"),                                    # lỗi dữ liệu
        {"_malformed_json": "{bad", "_error": "x", "source_row": None},
    ]
    st = LocalStorage(tmp_path)
    stats = process_stream(msgs, st, LAYOUT, fixed_fx(), batch_size=3, run_id="t")
    assert (stats["valid"], stats["fraud_excluded"], stats["rejected"], stats["duplicate_skipped"]) == (3, 1, 2, 1)
    assert stats["valid_amount_usd"] == 140.0

    data = load_processed(st, LAYOUT)
    aggs = build_aggregates(data["valid"], data["fraud"])
    by_m = aggs["agg_by_merchant"].set_index("merchant_name")
    assert by_m.loc["M1", "txn_count"] == 2 and by_m.loc["M1", "total_amount_usd"] == 90.0
    assert by_m.loc["M1", "refund_count"] == 1
    assert set(aggs["agg_by_year"]["year"]) == {2002, 2003}
    assert aggs["agg_by_day"]["txn_date"].tolist()[0] == "01/09/2002"
    assert aggs["fraud_by_city"]["fraud_count"].sum() == 1
    assert reconcile(data["valid"], aggs)["all_ok"]
    assert list(pd.read_csv(tmp_path / "processed/valid/part-t-00000.csv").columns) == PROCESSED_COLUMNS
