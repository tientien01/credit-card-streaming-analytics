"""Producer: phát từng giao dịch từ CSV tới Kafka (hoặc file JSONL ở chế độ local) với khoảng nghỉ ngẫu nhiên.

Ví dụ:
    python -m src.ingestion.producer --sink kafka                                     # 1–5 giây/giao dịch
    python -m src.ingestion.producer --sink kafka --min-interval 0 --max-interval 0   # phát lại nhanh
    python -m src.ingestion.producer --sink jsonl --output data/stream/messages.jsonl
"""
from __future__ import annotations

import argparse
import json
import logging
import random
import time
from pathlib import Path
from typing import Callable, Iterable

from src.common.config import load_config, resolve_path
from src.ingestion.csv_reader import iter_messages

log = logging.getLogger("producer")


class JsonlSink:
    """Hàng đợi local dạng JSON Lines — cùng nội dung message với Kafka, dùng khi không có broker."""

    def __init__(self, path: str | Path, append: bool = False):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(self.path, "a" if append else "w", encoding="utf-8")

    def send(self, msg: dict) -> None:
        self._fh.write(json.dumps(msg, ensure_ascii=False) + "\n")
        self._fh.flush()

    def close(self) -> None:
        self._fh.close()


class KafkaSink:
    def __init__(self, bootstrap_servers: str, topic: str):
        from kafka import KafkaProducer  # import muộn: chế độ local không cần kafka-python

        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks="all",
            retries=5,
            linger_ms=5,
        )
        self.sent = 0
        self.errors = 0

    def _on_error(self, exc: BaseException) -> None:
        self.errors += 1
        log.error("Gửi Kafka lỗi: %s", exc)

    def send(self, msg: dict) -> None:
        self.producer.send(self.topic, key=msg["txn_id"], value=msg).add_errback(self._on_error)
        self.sent += 1

    def close(self) -> None:
        self.producer.flush(timeout=60)
        self.producer.close(timeout=60)


def stream_messages(messages: Iterable[dict], sink, min_interval: float, max_interval: float,
                    rng: random.Random | None = None, sleep: Callable[[float], None] = time.sleep,
                    log_every: int = 1000) -> dict:
    """Gửi từng message, nghỉ uniform(min,max) giây giữa hai message. Trả về thống kê đã đo."""
    if min_interval < 0 or max_interval < min_interval:
        raise ValueError("Yêu cầu 0 <= min_interval <= max_interval")
    rng = rng or random.Random()
    count = 0
    planned_waits: list[float] = []
    gaps: list[float] = []
    t0 = time.perf_counter()
    last = None
    for msg in messages:
        if count > 0 and max_interval > 0:
            wait = rng.uniform(min_interval, max_interval)
            planned_waits.append(wait)
            sleep(wait)
        now = time.perf_counter()
        if last is not None:
            gaps.append(now - last)
        last = now
        sink.send(msg)
        count += 1
        if log_every and count % log_every == 0:
            log.info("Đã phát %d giao dịch", count)
    elapsed = time.perf_counter() - t0

    def _r(x):
        return round(x, 3) if x is not None else None

    return {
        "messages_sent": count,
        "elapsed_sec": _r(elapsed),
        "planned_wait_total_sec": _r(sum(planned_waits)),
        "planned_wait_min_sec": _r(min(planned_waits)) if planned_waits else None,
        "planned_wait_max_sec": _r(max(planned_waits)) if planned_waits else None,
        "measured_gap_min_sec": _r(min(gaps)) if gaps else None,
        "measured_gap_max_sec": _r(max(gaps)) if gaps else None,
        "measured_gap_mean_sec": _r(sum(gaps) / len(gaps)) if gaps else None,
    }


def main(argv: list[str] | None = None) -> dict:
    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--csv", default=cfg["dataset"]["csv_path"])
    p.add_argument("--sink", choices=["kafka", "jsonl"], default="kafka")
    p.add_argument("--output", default="data/stream/messages.jsonl", help="file JSONL khi --sink jsonl")
    p.add_argument("--bootstrap-servers", default=cfg["kafka"]["bootstrap_servers"])
    p.add_argument("--topic", default=cfg["kafka"]["topic"])
    p.add_argument("--min-interval", type=float, default=cfg["producer"]["min_interval_sec"])
    p.add_argument("--max-interval", type=float, default=cfg["producer"]["max_interval_sec"])
    p.add_argument("--max-records", type=int, default=cfg["producer"]["max_records"])
    p.add_argument("--start-row", type=int, default=cfg["producer"]["start_row"])
    p.add_argument("--seed", type=int, default=cfg["producer"]["random_seed"])
    p.add_argument("--stats-out", default=None, help="ghi thống kê lần chạy ra file JSON")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    msgs = iter_messages(resolve_path(args.csv), start_row=args.start_row, max_records=args.max_records)
    sink = (KafkaSink(args.bootstrap_servers, args.topic) if args.sink == "kafka"
            else JsonlSink(resolve_path(args.output)))
    try:
        stats = stream_messages(msgs, sink, args.min_interval, args.max_interval, random.Random(args.seed))
    finally:
        sink.close()
    stats.update({"sink": args.sink, "topic": args.topic if args.sink == "kafka" else None,
                  "csv": str(args.csv), "min_interval": args.min_interval, "max_interval": args.max_interval})
    if isinstance(sink, KafkaSink):
        stats["kafka_send_errors"] = sink.errors
    log.info("Thống kê producer: %s", stats)
    if args.stats_out:
        out = resolve_path(args.stats_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    return stats


if __name__ == "__main__":
    main()
