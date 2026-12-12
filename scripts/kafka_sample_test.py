"""Biên bản kiểm thử Kafka (K03/K04, checklist T01): phát sample_20.csv qua Kafka rồi đọc lại và đối chiếu.

Các bước:
  1. Tạo topic kiểm thử riêng (mặc định cc-sample20-<thời điểm>) để không lẫn dữ liệu topic chính.
  2. Chạy producer của dự án với khoảng nghỉ ngẫu nhiên 1–5 giây.
  3. Consumer đọc toàn bộ topic từ đầu và kiểm tra:
     - đủ số message, đúng thứ tự, key = txn_id;
     - từng trường trong message khớp giá trị cột tương ứng trong CSV;
     - khoảng cách giữa hai message liên tiếp (timestamp do Kafka ghi) nằm trong [min, max] giây.
  4. Ghi kết quả ra JSON (mặc định deliverables/evidence/kafka_local/sample20_test.json).

    python scripts/kafka_sample_test.py
    python scripts/kafka_sample_test.py --delete-topic   # xóa topic kiểm thử sau khi chạy

Mặc định GIỮ topic: trên Windows, xóa topic có thể làm broker tự tắt (KAFKA-1194, không xóa được file đang mở).
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.common.config import resolve_path  # noqa: E402
from src.common.schema import SOURCE_TO_MESSAGE  # noqa: E402
from src.ingestion import producer  # noqa: E402

# Sai số cho phép khi so khoảng cách giữa hai message: thời gian gửi + độ phân giải timestamp Kafka (ms).
GAP_TOLERANCE_SEC = 0.25


def main(argv=None) -> dict:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--csv", default="data/samples/sample_20.csv")
    p.add_argument("--bootstrap-servers", default="localhost:9092")
    p.add_argument("--topic", default=None)
    p.add_argument("--min-interval", type=float, default=1.0)
    p.add_argument("--max-interval", type=float, default=5.0)
    p.add_argument("--seed", type=int, default=20)
    p.add_argument("--out", default="deliverables/evidence/kafka_local/sample20_test.json")
    p.add_argument("--delete-topic", action="store_true")
    args = p.parse_args(argv)

    from kafka import KafkaConsumer
    from kafka.admin import KafkaAdminClient, NewTopic

    topic = args.topic or f"cc-sample20-{datetime.now().strftime('%Y%m%d%H%M%S')}"
    out = resolve_path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    with open(resolve_path(args.csv), newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))

    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap_servers)
    admin.create_topics([NewTopic(topic, 1, 1)])
    try:
        stats_path = out.with_name(out.stem + "_producer.json")
        stats = producer.main(["--sink", "kafka", "--csv", args.csv, "--topic", topic,
                               "--bootstrap-servers", args.bootstrap_servers,
                               "--min-interval", str(args.min_interval), "--max-interval", str(args.max_interval),
                               "--max-records", str(len(rows)), "--seed", str(args.seed),
                               "--stats-out", str(stats_path)])

        consumer = KafkaConsumer(topic, bootstrap_servers=args.bootstrap_servers, auto_offset_reset="earliest",
                                 enable_auto_commit=False, consumer_timeout_ms=10000, group_id=f"verify-{topic}")
        records = list(consumer)
        consumer.close()

        field_mismatches = []
        received = []
        for i, rec in enumerate(records):
            msg = json.loads(rec.value.decode("utf-8"))
            received.append({"offset": rec.offset, "kafka_timestamp_ms": rec.timestamp, "key": rec.key.decode(),
                             "txn_id": msg.get("txn_id"), "time": msg.get("time"), "amount": msg.get("amount"),
                             "merchant_city": msg.get("merchant_city"), "is_fraud": msg.get("is_fraud")})
            if i >= len(rows):
                continue
            for col, field in SOURCE_TO_MESSAGE.items():
                if msg.get(field) != (rows[i][col] or "").strip():
                    field_mismatches.append({"row": i + 1, "field": field, "csv": rows[i][col], "kafka": msg.get(field)})
            if rec.key.decode() != msg.get("txn_id") or msg.get("source_row") != i + 1:
                field_mismatches.append({"row": i + 1, "field": "key/source_row", "kafka": [rec.key.decode(),
                                                                                         msg.get("source_row")]})

        gaps = [round((b.timestamp - a.timestamp) / 1000, 3) for a, b in zip(records, records[1:])]
        lo, hi = args.min_interval - GAP_TOLERANCE_SEC, args.max_interval + GAP_TOLERANCE_SEC
        gaps_out = [g for g in gaps if not lo <= g <= hi]

        checks = {
            "count_ok": len(records) == len(rows),
            "order_ok": [r.offset for r in records] == list(range(len(records))),
            "fields_ok": not field_mismatches,
            "interval_ok": bool(gaps) and not gaps_out,
            "producer_errors_ok": stats.get("kafka_send_errors") == 0,
        }
        result = {
            "tested_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "bootstrap_servers": args.bootstrap_servers, "topic": topic, "csv": args.csv,
            "expected": len(rows), "received": len(records),
            "interval_bounds_sec": [args.min_interval, args.max_interval], "gap_tolerance_sec": GAP_TOLERANCE_SEC,
            "kafka_gap_min_sec": min(gaps) if gaps else None, "kafka_gap_max_sec": max(gaps) if gaps else None,
            "kafka_gap_mean_sec": round(sum(gaps) / len(gaps), 3) if gaps else None,
            "gaps_sec": gaps, "gaps_out_of_bounds": gaps_out,
            "field_mismatches": field_mismatches, "checks": checks, "passed": all(checks.values()),
            "producer_stats": stats, "messages": received,
        }
    finally:
        if args.delete_topic:
            admin.delete_topics([topic])
        admin.close()
        time.sleep(0.5)

    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Topic {topic}: nhận {result['received']}/{result['expected']} message; "
          f"khoảng cách Kafka {result['kafka_gap_min_sec']}–{result['kafka_gap_max_sec']}s; "
          f"checks={checks} -> {'ĐẠT' if result['passed'] else 'KHÔNG ĐẠT'}")
    print(f"Kết quả: {out}")
    return result


if __name__ == "__main__":
    sys.exit(0 if main()["passed"] else 1)
