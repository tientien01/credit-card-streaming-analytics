"""Chụp snapshot CSV xuất trên storage (HDFS/local) và so sánh hai lần chạy DAG: chạy lại không được đếm trùng.

    python scripts/check_exports.py snapshot --run-id <id> --out snap.json
    python scripts/check_exports.py compare snap1.json snap2.json --out rerun_compare.json

Snapshot gồm, cho mỗi CSV trong <storage>/exports: số dòng, sha256, tổng txn_count / total_amount_usd /
total_amount_vnd (nếu có cột). kpi_summary.csv có cột generated_at đổi theo mỗi lần chạy nên chỉ so số liệu,
không so sha256.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.common.config import load_config  # noqa: E402
from src.storage.adapters import get_storage  # noqa: E402

MEASURES = ("txn_count", "total_amount_usd", "total_amount_vnd", "valid_txn_count", "valid_amount_vnd",
            "fraud_excluded_count")
VOLATILE = {"kpi_summary.csv"}  # có generated_at


def snapshot(run_id: str, dag_state: str | None) -> dict:
    cfg = load_config()
    st = get_storage(cfg)
    exports = cfg["storage"]["layout"]["exports"]
    files = {}
    for path in sorted(st.list_files(exports, ".csv")):
        data = st.read_bytes(path)
        df = pd.read_csv(io.BytesIO(data))
        entry = {"rows": len(df), "sha256": hashlib.sha256(data).hexdigest()}
        for m in MEASURES:
            if m in df.columns:
                entry[m] = round(float(df[m].sum()), 2)
        files[path.rsplit("/", 1)[-1]] = entry
    marker = f"{exports}/_LAST_REFRESH.json"
    last = json.loads(st.read_bytes(marker)) if st.exists(marker) else None
    return {"run_id": run_id, "dag_state": dag_state, "storage": st.uri(exports),
            "taken_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "last_refresh_marker": last, "files": files}


def compare(snaps: list[dict]) -> dict:
    base = snaps[0]
    diffs = []
    for other in snaps[1:]:
        if set(other["files"]) != set(base["files"]):
            diffs.append({"run_id": other["run_id"], "problem": "khác danh sách file",
                          "only_first": sorted(set(base["files"]) - set(other["files"])),
                          "only_other": sorted(set(other["files"]) - set(base["files"]))})
        for name, a in base["files"].items():
            b = other["files"].get(name)
            if b is None:
                continue
            keys = [k for k in a if k != "sha256" or name not in VOLATILE]
            changed = {k: [a.get(k), b.get(k)] for k in keys if a.get(k) != b.get(k)}
            if changed:
                diffs.append({"run_id": other["run_id"], "file": name, "changed": changed})
    return {"runs": [s["run_id"] for s in snaps], "dag_states": [s.get("dag_state") for s in snaps],
            "files_compared": len(base["files"]), "identical": not diffs, "differences": diffs,
            "conclusion": ("Chạy lại cho kết quả giống hệt: không đếm trùng." if not diffs
                           else "Kết quả khác nhau giữa các lần chạy, xem differences.")}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("snapshot")
    s.add_argument("--run-id", required=True)
    s.add_argument("--dag-state")
    s.add_argument("--out", required=True)
    c = sub.add_parser("compare")
    c.add_argument("snapshots", nargs="+")
    c.add_argument("--out", required=True)
    args = p.parse_args(argv)
    if args.cmd == "snapshot":
        result = snapshot(args.run_id, args.dag_state)
        print(f"Snapshot {args.run_id}: {len(result['files'])} file CSV tại {result['storage']}")
    else:
        result = compare([json.loads(Path(f).read_text(encoding="utf-8")) for f in args.snapshots])
        print(result["conclusion"])
        for d in result["differences"]:
            print("  ", json.dumps(d, ensure_ascii=False))
    Path(args.out).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0 if args.cmd == "snapshot" or result["identical"] else 1


if __name__ == "__main__":
    sys.exit(main())
