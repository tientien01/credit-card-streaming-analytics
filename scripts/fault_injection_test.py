"""KIỂM THỬ xử lý lỗi trên hạ tầng thật (Kafka + Spark + HDFS). KHÔNG phải dữ liệu nghiệp vụ.

Gửi 20 dòng đầu của dataset thật + các message lỗi được chế tạo có chủ đích vào topic riêng
`credit-card-transactions-faults`; sau đó chạy:
    scripts\\run_spark_stream.ps1 --topic credit-card-transactions-faults --available-now \\
        --output-root hdfs://localhost:9000/credit_card_analytics/fault_test_v3 --metrics-out deliverables/evidence/fault_test_batches.jsonl
và kiểm tra processed/rejected bằng:  python scripts/fault_injection_test.py --verify
"""
from __future__ import annotations

import argparse
import io
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.config import load_config, resolve_path  # noqa: E402
from src.ingestion.csv_reader import iter_messages  # noqa: E402

TOPIC = "credit-card-transactions-faults"
ROOT = "fault_test_v3"  # v1: trước khi sửa escape CSV; v2: trước khi sửa nhãn malformed_json


def bad_messages(template: dict) -> list[tuple[str, bytes]]:
    def m(txn, **over):
        d = {**template, "txn_id": txn, "source_row": 900000 + len(txn), **over}
        return txn, json.dumps(d).encode()

    return [
        m("FAULT-AMOUNT", amount="12,50 USD"),
        m("FAULT-DATE", month="2", day="30"),
        m("FAULT-TIME", time="25:61"),
        m("FAULT-FRAUDFLAG", is_fraud="maybe"),
        m("FAULT-MISSING", merchant_name=""),
        m("FAULT-USER", user="abc"),
        ("FAULT-JSON", b'{"txn_id": "FAULT-JSON", "amount": '),     # JSON hỏng
        m("U0-C0-R000001"),                                          # trùng txn_id với dòng 1 -> khử trùng
    ]


def send() -> dict:
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    cfg = load_config()
    admin = KafkaAdminClient(bootstrap_servers=cfg["kafka"]["bootstrap_servers"])
    try:
        admin.create_topics([NewTopic(TOPIC, 1, 1)])
    except TopicAlreadyExistsError:
        pass
    admin.close()
    good = list(iter_messages(resolve_path(cfg["dataset"]["csv_path"]), max_records=20))
    p = KafkaProducer(bootstrap_servers=cfg["kafka"]["bootstrap_servers"], acks="all")
    for g in good:
        p.send(TOPIC, key=g["txn_id"].encode(), value=json.dumps(g).encode())
    bad = bad_messages(good[0])
    for k, v in bad:
        p.send(TOPIC, key=k.encode(), value=v)
    p.flush()
    p.close()
    return {"topic": TOPIC, "good_sent": len(good), "fault_sent": len(bad)}


def verify() -> dict:
    import pandas as pd

    from src.storage.adapters import HdfsStorage

    cfg = load_config()
    s = cfg["storage"]
    st = HdfsStorage(s["webhdfs_url"], s["hdfs_root"] + "/" + ROOT, s.get("hdfs_user"), s["webhdfs_datanode_host"])
    out = {}
    for kind in ("valid", "fraud", "rejected"):
        files = st.list_files(f"processed/{kind}", ".csv")
        frames = [pd.read_csv(io.BytesIO(st.read_bytes(f)), dtype=str, keep_default_na=False) for f in files]
        df = pd.concat(frames) if frames else pd.DataFrame()
        out[kind] = len(df)
        if kind == "rejected" and len(df):
            out["reject_reasons"] = df["reject_reason"].str.split(":").str[0].value_counts().to_dict()
    res = resolve_path("deliverables/evidence/fault_injection_result.json")
    res.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--verify", action="store_true")
    a = ap.parse_args()
    print(json.dumps(verify() if a.verify else send(), ensure_ascii=False, indent=2))
