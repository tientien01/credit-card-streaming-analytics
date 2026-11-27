"""Chạy end-to-end chế độ LOCAL (không cần Kafka/Spark/HDFS):
CSV -> producer (JSONL, khoảng nghỉ cấu hình được) -> local_processor -> storage local/HDFS -> analytics -> CSV Power BI.

    python scripts/run_local_pipeline.py                          # toàn bộ dataset, không nghỉ (phát lại nhanh)
    python scripts/run_local_pipeline.py --min-interval 1 --max-interval 5 --max-records 10   # đúng nhịp 1–5 giây
    python scripts/run_local_pipeline.py --storage hdfs --publish # ghi processed + exports lên HDFS qua WebHDFS

Mỗi lần chạy ghi vào thư mục riêng data/lake/<run_id>/ (local) để không đếm trùng giữa các lần chạy,
và lưu số liệu đo được vào deliverables/evidence/local_run_<run_id>.json.
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.analytics import aggregate  # noqa: E402
from src.common.config import load_config, resolve_path  # noqa: E402
from src.ingestion.csv_reader import iter_messages  # noqa: E402
from src.ingestion.producer import JsonlSink, stream_messages  # noqa: E402
from src.processing.fx import FxQuote, FxRateProvider  # noqa: E402
from src.processing.local_processor import iter_jsonl, process_stream  # noqa: E402
from src.storage.adapters import get_storage  # noqa: E402


def main(argv=None) -> dict:
    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--csv", default=cfg["dataset"]["csv_path"])
    p.add_argument("--min-interval", type=float, default=0.0)
    p.add_argument("--max-interval", type=float, default=0.0)
    p.add_argument("--max-records", type=int, default=None)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--storage", choices=["local", "hdfs"], default="local")
    p.add_argument("--hdfs-root", default=None, help="ghi đè storage.hdfs_root khi --storage hdfs")
    p.add_argument("--publish", action="store_true", help="đẩy CSV export lên <storage>/exports")
    p.add_argument("--export-dir", default=None)
    p.add_argument("--fx-rate", type=float, default=None, help="ép tỷ giá cố định (kiểm thử/tái lập)")
    args = p.parse_args(argv)

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    t0 = time.perf_counter()
    if args.storage == "local":
        cfg["storage"]["local_root"] = f"data/lake/run_{run_id}"
    elif args.hdfs_root:
        cfg["storage"]["hdfs_root"] = args.hdfs_root
    queue_path = resolve_path(f"data/stream/messages_{run_id}.jsonl")

    # 1) Producer -> hàng đợi JSONL (cùng contract message với Kafka)
    sink = JsonlSink(queue_path)
    try:
        prod = stream_messages(iter_messages(resolve_path(args.csv), max_records=args.max_records), sink,
                               args.min_interval, args.max_interval, random.Random(args.seed), log_every=5000)
    finally:
        sink.close()
    print("[1/3] producer:", json.dumps(prod, ensure_ascii=False))

    # 2) Processing
    fx = FxRateProvider(cfg["fx"])
    if args.fx_rate:
        fx._quote, fx._ts = FxQuote(args.fx_rate, "manual", datetime.now(timezone.utc).isoformat(), "--fx-rate"), \
            time.monotonic()
        fx.cfg = {**cfg["fx"], "cache_ttl_sec": float("inf")}
    storage = get_storage(cfg, args.storage)
    proc = process_stream(iter_jsonl(queue_path), storage, cfg["storage"]["layout"], fx,
                          cfg["processing"]["batch_size"], run_id)
    print("[2/3] processing:", json.dumps(proc, ensure_ascii=False))

    # 3) Analytics + export
    summary = aggregate.run(args.storage, args.publish, args.export_dir, cfg)
    print("[3/3] analytics KPI:", json.dumps(summary["kpi"], ensure_ascii=False, default=str))
    print("      reconciliation all_ok =", summary["reconciliation"]["all_ok"])

    report = {
        "run_id": run_id,
        "mode": "local_end_to_end",
        "command": "python scripts/run_local_pipeline.py " + " ".join(argv if argv is not None else sys.argv[1:]),
        "dataset": str(args.csv),
        "queue_file": str(queue_path),
        "producer": prod,
        "processing": proc,
        "analytics": {k: summary[k] for k in ("storage_backend", "source_root", "export_dir", "valid_rows_read",
                                               "fraud_rows_read", "rejected_rows_read", "kpi", "reconciliation")},
        "export_files": [{k: f[k] for k in ("file", "rows") if k in f} | (
            {"published_to": f["published_to"]} if "published_to" in f else {}) for f in summary["files"]],
        "total_elapsed_sec": round(time.perf_counter() - t0, 2),
    }
    out = resolve_path(f"deliverables/evidence/local_run_{run_id}.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print("Evidence:", out)
    return report


if __name__ == "__main__":
    main()
