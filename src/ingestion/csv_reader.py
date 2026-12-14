"""Đọc CSV nguồn từng dòng và chuyển thành message theo contract Kafka (contracts/kafka_message.schema.json)."""
from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from src.common.schema import CONTRACT_VERSION, SOURCE_COLUMNS, SOURCE_TO_MESSAGE


class SourceSchemaError(ValueError):
    """Header CSV thiếu cột bắt buộc."""


def make_txn_id(user: str, card: str, source_row: int) -> str:
    """Khóa giao dịch xác định (deterministic) để chống đếm trùng khi phát lại."""
    return f"U{user or 'NA'}-C{card or 'NA'}-R{source_row:06d}"


def row_to_message(row: dict, source_row: int) -> dict:
    msg: dict = {"schema_version": CONTRACT_VERSION, "source_row": source_row}
    for src_col, field in SOURCE_TO_MESSAGE.items():
        value = row.get(src_col)
        msg[field] = "" if value is None else str(value).strip()
    # Dòng có số cột sai: csv.DictReader gom phần thừa vào key None, phần thiếu thành None.
    if row.get(None):
        msg["_extra_fields"] = len(row[None])
    msg["txn_id"] = make_txn_id(msg["user"], msg["card"], source_row)
    msg["produced_at"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    return msg


def iter_messages(csv_path: str | Path, start_row: int = 1, max_records: int | None = None,
                  encoding: str = "utf-8") -> Iterator[dict]:
    """Sinh message cho từng dòng dữ liệu. source_row = số thứ tự dòng dữ liệu (1 = dòng đầu sau header)."""
    with open(csv_path, newline="", encoding=encoding) as fh:
        reader = csv.DictReader(fh)
        missing = [c for c in SOURCE_COLUMNS if c not in (reader.fieldnames or [])]
        if missing:
            raise SourceSchemaError(f"CSV thiếu cột: {missing}")
        emitted = 0
        for idx, row in enumerate(reader, start=1):
            if idx < start_row:
                continue
            if max_records is not None and emitted >= max_records:
                break
            yield row_to_message(row, idx)
            emitted += 1
