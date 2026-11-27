"""Đối soát từng dòng các bảng tổng hợp giữa hai đường analytics (pandas/WebHDFS và PySpark) và với CSV gốc.

    python scripts/reconcile_exports.py [--a data/exports] [--b data/exports/spark] [--out deliverables/evidence/reconciliation.json]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.common.config import load_config, resolve_path  # noqa: E402

KEYS = {"agg_by_merchant": ["merchant_name"], "agg_by_day": ["txn_date_iso"], "agg_by_month": ["year", "month"],
        "agg_by_year": ["year"]}


def compare(a: pd.DataFrame, b: pd.DataFrame, keys: list[str]) -> dict:
    m = a.merge(b, on=keys, how="outer", suffixes=("_a", "_b"), indicator=True)
    only = int((m["_merge"] != "both").sum())
    both = m[m["_merge"] == "both"]
    cnt_diff = int((both["txn_count_a"] != both["txn_count_b"]).sum())
    usd_diff = int(((both["total_amount_usd_a"] - both["total_amount_usd_b"]).abs() > 0.005).sum())
    vnd_diff = int((both["total_amount_vnd_a"] != both["total_amount_vnd_b"]).sum())
    return {"rows_a": len(a), "rows_b": len(b), "keys_only_one_side": only, "count_mismatch": cnt_diff,
            "usd_mismatch": usd_diff, "vnd_mismatch": vnd_diff,
            "ok": only == 0 and cnt_diff == 0 and usd_diff == 0 and vnd_diff == 0}


def main(argv=None) -> dict:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--a", default="data/exports")
    p.add_argument("--b", default="data/exports/spark")
    p.add_argument("--out", default="deliverables/evidence/reconciliation.json")
    args = p.parse_args(argv)
    a_dir, b_dir = resolve_path(args.a), resolve_path(args.b)
    result = {"a": args.a, "b": args.b, "tables": {}}
    for name, keys in KEYS.items():
        dt = {"merchant_name": str, "txn_date_iso": str}
        a = pd.read_csv(a_dir / f"{name}.csv", encoding="utf-8-sig", dtype=dt)
        b = pd.read_csv(b_dir / f"{name}.csv", encoding="utf-8-sig", dtype=dt)
        result["tables"][name] = compare(a, b, keys)

    raw = pd.read_csv(resolve_path(load_config()["dataset"]["csv_path"]), dtype=str, keep_default_na=False)
    amt = raw["Amount"].str.replace("$", "", regex=False).astype(float)
    nf = raw["Is Fraud?"].str.strip().str.lower() == "no"
    year_a = pd.read_csv(a_dir / "agg_by_year.csv", encoding="utf-8-sig")
    result["source_check"] = {
        "raw_rows": len(raw), "raw_non_fraud": int(nf.sum()), "raw_fraud": int((~nf).sum()),
        "raw_non_fraud_amount_usd": round(float(amt[nf].sum()), 2),
        "export_txn_count": int(year_a["txn_count"].sum()),
        "export_amount_usd": round(float(year_a["total_amount_usd"].sum()), 2),
    }
    sc = result["source_check"]
    sc["ok"] = sc["raw_non_fraud"] == sc["export_txn_count"] and abs(
        sc["raw_non_fraud_amount_usd"] - sc["export_amount_usd"]) < 0.01
    result["all_ok"] = sc["ok"] and all(t["ok"] for t in result["tables"].values())
    out = resolve_path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return result


if __name__ == "__main__":
    main()
