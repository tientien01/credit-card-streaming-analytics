"""Bộ xử lý local (không cần Spark): đọc message từ JSONL hoặc Kafka, chuẩn hóa theo micro-batch, ghi ra storage.

Đây là phương án dự phòng/đối chiếu cho Spark Streaming (src/processing/spark_streaming.py); dùng cùng
transform và cùng layout đầu ra nên phần analytics không phân biệt nguồn.

Ví dụ:
    python -m src.processing.local_processor --source jsonl --input data/stream/messages.jsonl --storage local
    python -m src.processing.local_processor --source kafka --storage hdfs --idle-timeout 20
"""
from __future__ import annotations

import argparse
import json
import logging
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from typing import Iterable, Iterator

from src.common.config import load_config, resolve_path
from src.common.schema import PROCESSED_COLUMNS, REJECTED_COLUMNS
from src.processing.fx import FxRateProvider
from src.processing.transform import FRAUD, REJECTED, VALID, normalize_message
from src.storage.adapters import get_storage, records_to_csv_bytes

log = logging.getLogger("local_processor")


def iter_jsonl(path) -> Iterator[dict]:
    with open(path, encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as exc:
                # message hỏng vẫn đi qua transform để thành bản ghi rejected (không làm dừng pipeline)
                yield {"_malformed_json": line[:500], "_error": str(exc), "source_row": None, "_line": lineno}


def iter_kafka(cfg: dict, idle_timeout: float, group_id: str | None, from_beginning: bool) -> Iterator[dict]:
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        cfg["kafka"]["topic"],
        bootstrap_servers=cfg["kafka"]["bootstrap_servers"],
        group_id=group_id or cfg["kafka"]["consumer_group"],
        auto_offset_reset="earliest" if from_beginning else "latest",
        enable_auto_commit=True,
        consumer_timeout_ms=int(idle_timeout * 1000),
    )
    try:
        for rec in consumer:
            try:
                yield json.loads(rec.value.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                yield {"_malformed_json": repr(rec.value[:500]), "_error": str(exc), "source_row": None}
    finally:
        consumer.close()


def _batched(it: Iterable[dict], size: int) -> Iterator[list[dict]]:
    batch: list[dict] = []
    for x in it:
        batch.append(x)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def process_stream(messages: Iterable[dict], storage, layout: dict, fx: FxRateProvider,
                   batch_size: int = 500, run_id: str | None = None) -> dict:
    run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    for key in ("valid", "fraud", "rejected"):
        storage.mkdirs(layout[key])
    counts: Counter = Counter()
    reasons: Counter = Counter()
    seen: set[str] = set()
    sums = {"valid_amount_usd": 0.0, "valid_amount_vnd": 0, "fraud_amount_usd": 0.0}
    fx_sources: Counter = Counter()
    t0 = time.perf_counter()
    for b_idx, batch in enumerate(_batched(messages, batch_size)):
        quote = fx.get_quote()  # tỷ giá được làm mới theo TTL, áp dụng cho cả micro-batch
        fx_sources[quote.source] += 1
        out = {VALID: [], FRAUD: [], REJECTED: []}
        processed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        for msg in batch:
            counts["input"] += 1
            if "_malformed_json" in msg:
                status, rec = REJECTED, {"txn_id": None, "source_row": None, "reject_reason": "malformed_json",
                                         "raw_json": msg["_malformed_json"], "processed_at": processed_at}
            else:
                txn_id = msg.get("txn_id")
                if txn_id and txn_id in seen:
                    counts["duplicate_skipped"] += 1
                    continue
                if txn_id:
                    seen.add(txn_id)
                status, rec = normalize_message(msg, quote.rate, quote.source, quote.fetched_at, processed_at)
            out[status].append(rec)
            counts[status] += 1
            if status == REJECTED:
                reasons[rec["reject_reason"].split(":")[0]] += 1
            elif status == VALID:
                sums["valid_amount_usd"] += rec["amount_usd"]
                sums["valid_amount_vnd"] += rec["amount_vnd"]
            else:
                sums["fraud_amount_usd"] += rec["amount_usd"]
        part = f"part-{run_id}-{b_idx:05d}.csv"
        for status, cols in ((VALID, PROCESSED_COLUMNS), (FRAUD, PROCESSED_COLUMNS), (REJECTED, REJECTED_COLUMNS)):
            if out[status]:
                storage.write_bytes(f"{layout[status]}/{part}", records_to_csv_bytes(out[status], cols))
        counts["batches"] += 1
        log.info("batch %d: %s", b_idx, {k: len(v) for k, v in out.items()})
    return {
        "run_id": run_id,
        "storage_backend": storage.backend,
        "storage_root": storage.uri(),
        "input_messages": counts["input"],
        "valid": counts[VALID],
        "fraud_excluded": counts[FRAUD],
        "rejected": counts[REJECTED],
        "duplicate_skipped": counts["duplicate_skipped"],
        "batches": counts["batches"],
        "reject_reasons": dict(reasons),
        "valid_amount_usd": round(sums["valid_amount_usd"], 2),
        "valid_amount_vnd": sums["valid_amount_vnd"],
        "fraud_amount_usd": round(sums["fraud_amount_usd"], 2),
        "fx_quote": fx.get_quote().to_dict(),
        "fx_fallback_attempts": fx.attempt_log,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


def main(argv: list[str] | None = None) -> dict:
    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", choices=["jsonl", "kafka"], default="jsonl")
    p.add_argument("--input", default="data/stream/messages.jsonl")
    p.add_argument("--storage", choices=["local", "hdfs"], default=cfg["storage"]["backend"])
    p.add_argument("--batch-size", type=int, default=cfg["processing"]["batch_size"])
    p.add_argument("--idle-timeout", type=float, default=15.0, help="Kafka: dừng sau N giây không có message")
    p.add_argument("--group-id", default=None)
    p.add_argument("--from-beginning", action="store_true", help="Kafka: đọc từ offset sớm nhất")
    p.add_argument("--fx-rate", type=float, default=None, help="ép tỷ giá cố định (fx_source=manual)")
    p.add_argument("--stats-out", default=None)
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    fx = FxRateProvider(cfg["fx"])
    if args.fx_rate:
        from src.processing.fx import FxQuote, _now
        fx._quote, fx._ts = FxQuote(args.fx_rate, "manual", _now(), "--fx-rate"), time.monotonic()
        fx.cfg = {**cfg["fx"], "cache_ttl_sec": float("inf")}
    storage = get_storage(cfg, args.storage)
    msgs = (iter_jsonl(resolve_path(args.input)) if args.source == "jsonl"
            else iter_kafka(cfg, args.idle_timeout, args.group_id, args.from_beginning))
    stats = process_stream(msgs, storage, cfg["storage"]["layout"], fx, args.batch_size)
    stats["source"] = args.source
    log.info("Kết quả xử lý: %s", json.dumps(stats, ensure_ascii=False))
    if args.stats_out:
        out = resolve_path(args.stats_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    return stats


if __name__ == "__main__":
    main()
