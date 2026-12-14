"""Tổng hợp giao dịch thành công (không gồm fraud) và xuất CSV cho Power BI.

Đọc processed/valid (+ processed/fraud, processed/rejected để báo cáo) từ storage local hoặc HDFS,
khử trùng theo txn_id, tính số lượng và tổng giá trị theo merchant / ngày / tháng / năm (+ bảng mở rộng),
ghi ra data/exports/ và (tùy chọn) đẩy lên <storage>/exports/.

    python -m src.analytics.aggregate --storage local
    python -m src.analytics.aggregate --storage hdfs --publish
"""
from __future__ import annotations

import argparse
import io
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.common.config import load_config, resolve_path
from src.storage.adapters import get_storage

log = logging.getLogger("analytics")

MEASURES = {
    "txn_count": ("txn_id", "count"),
    "total_amount_usd": ("amount_usd", "sum"),
    "total_amount_vnd": ("amount_vnd", "sum"),
    "refund_count": ("is_refund", "sum"),
    "error_count": ("has_error", "sum"),
}

DTYPES = {"txn_id": str, "merchant_name": str, "merchant_city": str, "merchant_state": str, "zip": str,
          "mcc": str, "errors": str, "use_chip": str, "txn_date": str, "txn_time": str, "txn_date_iso": str}


def _read_dir(storage, rel: str) -> pd.DataFrame:
    files = storage.list_files(rel, ".csv")
    frames = [pd.read_csv(io.BytesIO(storage.read_bytes(f)), dtype=DTYPES, keep_default_na=False,
                          na_values=[""]) for f in files]
    frames = [f for f in frames if not f.empty]
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def _bool(s: pd.Series) -> pd.Series:
    return s.astype(str).str.lower().isin(["true", "1"])


def load_processed(storage, layout: dict) -> dict:
    valid = _read_dir(storage, layout["valid"])
    fraud = _read_dir(storage, layout["fraud"])
    rejected = _read_dir(storage, layout["rejected"])
    info = {"valid_rows_read": len(valid), "fraud_rows_read": len(fraud), "rejected_rows_read": len(rejected)}
    for df in (valid, fraud):
        if not df.empty:
            for c in ("is_refund", "has_error", "is_fraud"):
                df[c] = _bool(df[c])
            df["errors"] = df["errors"].fillna("")
            df["merchant_city"] = df["merchant_city"].fillna("")
            df["merchant_state"] = df["merchant_state"].fillna("")
    if not valid.empty:
        before = len(valid)
        valid = valid.drop_duplicates("txn_id", keep="first")
        info["valid_duplicates_dropped"] = before - len(valid)
        # Phòng vệ: fraud không bao giờ được vào tập giao dịch thành công.
        leaked = int(valid["is_fraud"].sum())
        info["fraud_rows_in_valid_dropped"] = leaked
        valid = valid[~valid["is_fraud"]]
    if not fraud.empty:
        fraud = fraud.drop_duplicates("txn_id", keep="first")
    return {"valid": valid, "fraud": fraud, "rejected": rejected, "info": info}


def _agg(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    out = df.groupby(keys, dropna=False).agg(**MEASURES).reset_index()
    out["total_amount_usd"] = out["total_amount_usd"].round(2)
    out["total_amount_vnd"] = out["total_amount_vnd"].round(0).astype("int64")
    for c in ("refund_count", "error_count"):
        out[c] = out[c].astype("int64")
    return out


def build_aggregates(valid: pd.DataFrame, fraud: pd.DataFrame) -> dict[str, pd.DataFrame]:
    v = valid.copy()
    v["year_month"] = v["year"].astype(int).map("{:04d}".format) + "-" + v["month"].astype(int).map("{:02d}".format)
    by_merchant = _agg(v, ["merchant_name"])
    first_last = v.groupby("merchant_name")["txn_date_iso"].agg(first_txn_date="min", last_txn_date="max")
    by_merchant = by_merchant.merge(first_last.reset_index(), on="merchant_name")
    city_mode = (v.groupby("merchant_name")["merchant_city"]
                 .agg(lambda s: s.value_counts().index[0] if len(s) else "").rename("main_city"))
    by_merchant = by_merchant.merge(city_mode.reset_index(), on="merchant_name")
    by_merchant = by_merchant.sort_values(["total_amount_usd", "merchant_name"], ascending=[False, True])

    by_day = _agg(v, ["txn_date_iso", "txn_date", "year", "month", "day", "weekday"]).sort_values("txn_date_iso")
    by_month = _agg(v, ["year", "month", "year_month"]).sort_values(["year", "month"])
    by_year = _agg(v, ["year"]).sort_values("year")
    merchant_month = _agg(v, ["merchant_name", "year", "month", "year_month"]).sort_values(
        ["year", "month", "merchant_name"])
    by_city = _agg(v, ["merchant_city", "merchant_state"]).sort_values("txn_count", ascending=False)
    by_hour = _agg(v, ["hour"]).sort_values("hour")

    if fraud.empty:
        fraud_by_city = pd.DataFrame(columns=["merchant_city", "merchant_state", "fraud_count", "fraud_amount_usd"])
    else:
        fraud_by_city = (fraud.groupby(["merchant_city", "merchant_state"], dropna=False)
                         .agg(fraud_count=("txn_id", "count"), fraud_amount_usd=("amount_usd", "sum"))
                         .reset_index().sort_values("fraud_count", ascending=False))
        fraud_by_city["fraud_amount_usd"] = fraud_by_city["fraud_amount_usd"].round(2)

    return {
        "agg_by_merchant": by_merchant,
        "agg_by_day": by_day,
        "agg_by_month": by_month,
        "agg_by_year": by_year,
        "agg_merchant_by_month": merchant_month,
        "agg_by_city": by_city,
        "agg_by_hour": by_hour,
        "fraud_by_city": fraud_by_city,
    }


def reconcile(valid: pd.DataFrame, aggs: dict[str, pd.DataFrame]) -> dict:
    """Mọi bảng tổng hợp phải cộng lại đúng bằng tổng của tập valid."""
    exp_n = len(valid)
    exp_usd = round(float(valid["amount_usd"].sum()), 2)
    exp_vnd = int(valid["amount_vnd"].sum())
    checks = {}
    for name in ("agg_by_merchant", "agg_by_day", "agg_by_month", "agg_by_year", "agg_merchant_by_month",
                 "agg_by_city", "agg_by_hour"):
        a = aggs[name]
        checks[name] = {
            "txn_count_ok": int(a["txn_count"].sum()) == exp_n,
            "amount_usd_ok": abs(round(float(a["total_amount_usd"].sum()), 2) - exp_usd) < 0.05,
            "amount_vnd_ok": int(a["total_amount_vnd"].sum()) == exp_vnd,
        }
    return {"expected_txn_count": exp_n, "expected_amount_usd": exp_usd, "expected_amount_vnd": exp_vnd,
            "all_ok": all(all(c.values()) for c in checks.values()), "tables": checks}


def write_exports(tables: dict[str, pd.DataFrame], out_dir: Path, encoding: str,
                  storage=None, storage_rel: str | None = None) -> list[dict]:
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = []
    for name, df in tables.items():
        data = df.to_csv(index=False, lineterminator="\n").encode(encoding)
        (out_dir / f"{name}.csv").write_bytes(data)
        entry = {"file": f"{name}.csv", "rows": len(df), "columns": list(df.columns), "bytes": len(data)}
        if storage is not None and storage_rel:
            storage.write_bytes(f"{storage_rel}/{name}.csv", data, overwrite=True)
            entry["published_to"] = storage.uri(f"{storage_rel}/{name}.csv")
        manifest.append(entry)
    return manifest


def run(storage_backend: str, publish: bool = False, out_dir: str | None = None, cfg: dict | None = None) -> dict:
    cfg = cfg or load_config()
    storage = get_storage(cfg, storage_backend)
    layout = cfg["storage"]["layout"]
    data = load_processed(storage, layout)
    valid, fraud, rejected = data["valid"], data["fraud"], data["rejected"]
    if valid.empty:
        raise SystemExit(f"Không có dữ liệu valid tại {storage.uri(layout['valid'])} — chạy bước processing trước.")
    aggs = build_aggregates(valid, fraud)
    rec = reconcile(valid, aggs)
    tx_cols = ["txn_id", "user_id", "card_id", "card_key", "txn_date", "txn_time", "txn_date_iso", "year", "month",
               "day", "hour", "weekday", "merchant_name", "merchant_city", "merchant_state", "zip", "mcc",
               "use_chip", "errors", "has_error", "is_refund", "amount_usd", "fx_rate", "fx_source", "amount_vnd"]
    tables = {**aggs,
              "transactions_valid": valid[tx_cols].sort_values(["txn_date_iso", "txn_time", "txn_id"]),
              "transactions_fraud": (fraud[tx_cols] if not fraud.empty else pd.DataFrame(columns=tx_cols))}
    kpi = pd.DataFrame([{
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "storage_backend": storage.backend,
        "valid_txn_count": len(valid),
        "valid_amount_usd": rec["expected_amount_usd"],
        "valid_amount_vnd": rec["expected_amount_vnd"],
        "fraud_excluded_count": len(fraud),
        "fraud_amount_usd": round(float(fraud["amount_usd"].sum()), 2) if not fraud.empty else 0.0,
        "rejected_count": len(rejected),
        "merchant_count": valid["merchant_name"].nunique(),
        "first_txn_date": valid["txn_date_iso"].min(),
        "last_txn_date": valid["txn_date_iso"].max(),
        "fx_rate": float(valid["fx_rate"].iloc[0]),
        "fx_source": str(valid["fx_source"].iloc[0]),
    }])
    tables["kpi_summary"] = kpi
    out = resolve_path(out_dir or cfg["exports"]["local_dir"])
    manifest = write_exports(tables, out, cfg["exports"]["csv_encoding"],
                             storage if publish else None, layout["exports"] if publish else None)
    summary = {"storage_backend": storage.backend, "source_root": storage.uri(), "export_dir": str(out),
               **data["info"], "kpi": kpi.iloc[0].to_dict(), "reconciliation": rec, "files": manifest}
    (out / "export_manifest.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str),
                                             encoding="utf-8")
    if not rec["all_ok"]:
        raise SystemExit("Đối soát tổng hợp thất bại: " + json.dumps(rec, default=str))
    return summary


def main(argv: list[str] | None = None) -> dict:
    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--storage", choices=["local", "hdfs"], default=cfg["storage"]["backend"])
    p.add_argument("--publish", action="store_true", help="đẩy CSV xuất ra <storage>/exports/")
    p.add_argument("--out-dir", default=None)
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    summary = run(args.storage, args.publish, args.out_dir, cfg)
    log.info("KPI: %s", json.dumps(summary["kpi"], ensure_ascii=False, default=str))
    log.info("Đối soát: all_ok=%s", summary["reconciliation"]["all_ok"])
    return summary


if __name__ == "__main__":
    main()
