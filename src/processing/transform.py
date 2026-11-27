"""Chuẩn hóa một message giao dịch (bản Python thuần, dùng cho chế độ local và làm chuẩn đối chiếu với Spark).

Quy tắc (xem contracts/DATA_CONTRACT.md):
- Message thiếu trường bắt buộc / sai kiểu / ngày giờ không hợp lệ -> REJECTED kèm reject_reason.
- is_fraud = Yes -> FRAUD (lưu riêng, KHÔNG tính vào giao dịch thành công).
- Còn lại -> VALID. Ngày dd/mm/yyyy, giờ hh:mm:ss, số tiền USD -> VND theo tỷ giá kèm nguồn.
"""
from __future__ import annotations

import json
import re
from datetime import datetime, timezone

from src.common.schema import FRAUD_FALSE, FRAUD_TRUE, REQUIRED_MESSAGE_FIELDS

VALID, FRAUD, REJECTED = "valid", "fraud", "rejected"

_AMOUNT_RE = re.compile(r"^\s*(-)?\s*\$?\s*(-)?\s*(\d+(?:\.\d+)?)\s*$")
_TIME_RE = re.compile(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$")
_INT_RE = re.compile(r"^-?\d+(?:\.0+)?$")


class RecordError(ValueError):
    pass


def parse_amount(raw: str) -> float:
    """'$134.09' -> 134.09 ; '$-473.00' / '-$473' -> -473.0."""
    m = _AMOUNT_RE.match(raw or "")
    if not m:
        raise RecordError(f"invalid_amount:{raw!r}")
    neg = bool(m.group(1) or m.group(2))
    value = float(m.group(3))
    return -value if neg else value


def parse_fraud_flag(raw: str) -> bool:
    v = (raw or "").strip().lower()
    if v in FRAUD_TRUE:
        return True
    if v in FRAUD_FALSE:
        return False
    raise RecordError(f"invalid_fraud_flag:{raw!r}")


def _to_int(raw: str, field: str) -> int:
    if raw is None or not _INT_RE.match(str(raw).strip()):
        raise RecordError(f"invalid_{field}:{raw!r}")
    return int(float(raw))


def _clean_zip(raw: str) -> str:
    raw = (raw or "").strip()
    if raw.endswith(".0"):
        raw = raw[:-2]
    return raw.zfill(5) if raw.isdigit() else raw


def normalize_message(msg: dict, fx_rate: float, fx_source: str, fx_rate_at: str,
                      processed_at: str | None = None) -> tuple[str, dict]:
    """Trả về (status, record). status thuộc {valid, fraud, rejected}."""
    processed_at = processed_at or datetime.now(timezone.utc).isoformat(timespec="seconds")
    txn_id = (msg.get("txn_id") or "").strip() if isinstance(msg, dict) else ""
    source_row = msg.get("source_row") if isinstance(msg, dict) else None
    try:
        if not isinstance(msg, dict):
            raise RecordError("not_an_object")
        if msg.get("_extra_fields"):
            raise RecordError("column_count_mismatch")
        missing = [f for f in REQUIRED_MESSAGE_FIELDS if not str(msg.get(f) or "").strip()]
        if missing:
            raise RecordError("missing_fields:" + ",".join(missing))
        user_id = _to_int(msg["user"], "user")
        card_id = _to_int(msg["card"], "card")
        year, month, day = (_to_int(msg[k], k) for k in ("year", "month", "day"))
        tm = _TIME_RE.match(msg["time"].strip())
        if not tm:
            raise RecordError(f"invalid_time:{msg['time']!r}")
        hh, mm, ss = int(tm.group(1)), int(tm.group(2)), int(tm.group(3) or 0)
        try:
            ts = datetime(year, month, day, hh, mm, ss)
        except ValueError as exc:
            raise RecordError(f"invalid_datetime:{exc}") from None
        amount_usd = parse_amount(msg["amount"])
        is_fraud = parse_fraud_flag(msg["is_fraud"])
        mcc = msg.get("mcc", "").strip()
        errors = (msg.get("errors") or "").strip()
    except RecordError as exc:
        return REJECTED, {
            "txn_id": txn_id or None,
            "source_row": source_row,
            "reject_reason": str(exc),
            "raw_json": json.dumps(msg, ensure_ascii=False, default=str),
            "processed_at": processed_at,
        }

    record = {
        "txn_id": txn_id,
        "source_row": source_row,
        "user_id": user_id,
        "card_id": card_id,
        "card_key": f"{user_id}-{card_id}",
        "txn_date": ts.strftime("%d/%m/%Y"),
        "txn_time": ts.strftime("%H:%M:%S"),
        "txn_date_iso": ts.strftime("%Y-%m-%d"),
        "txn_timestamp": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "year": ts.year,
        "month": ts.month,
        "day": ts.day,
        "hour": ts.hour,
        "weekday": ts.strftime("%a"),
        "merchant_name": msg["merchant_name"].strip(),
        "merchant_city": (msg.get("merchant_city") or "").strip(),
        "merchant_state": (msg.get("merchant_state") or "").strip(),
        "zip": _clean_zip(msg.get("zip", "")),
        "mcc": mcc,
        "use_chip": (msg.get("use_chip") or "").strip(),
        "errors": errors,
        "has_error": bool(errors),
        "is_refund": amount_usd < 0,
        "is_fraud": is_fraud,
        "amount_usd": round(amount_usd, 2),
        "fx_rate": fx_rate,
        "fx_source": fx_source,
        "fx_rate_at": fx_rate_at,
        "amount_vnd": round(amount_usd * fx_rate),
        "processed_at": processed_at,
    }
    return (FRAUD if is_fraud else VALID), record
