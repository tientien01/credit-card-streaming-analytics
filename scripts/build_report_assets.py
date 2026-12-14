"""Vẽ hình cho báo cáo/slide từ kết quả THẬT (data/exports + deliverables/evidence). Không có số liệu nhập tay.

    python scripts/build_report_assets.py
Kết quả: deliverables/report/assets/*.png và assets/facts.json (số liệu dùng trong báo cáo).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter, MaxNLocator  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
EXP = ROOT / "data" / "exports"
EVI = ROOT / "deliverables" / "evidence"
OUT = ROOT / "deliverables" / "report" / "assets"

BLUE = "#257de0"
TEXT = "#191919"
TEXT2 = "#666666"
GRID = "#e6e6e6"

plt.rcParams.update({
    "font.family": "Arial", "font.size": 10, "axes.edgecolor": "#bbbbbb", "axes.labelcolor": TEXT2,
    "xtick.color": TEXT2, "ytick.color": TEXT2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.titleweight": "bold", "axes.titlesize": 11, "axes.titlecolor": TEXT, "axes.titlelocation": "left",
})


def _style(ax, axis="y", integer=False):
    ax.grid(axis=axis, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    target = ax.yaxis if axis == "y" else ax.xaxis
    if integer:
        target.set_major_locator(MaxNLocator(integer=True))
    # dấu thập phân kiểu Việt Nam, khớp với nhãn dữ liệu
    target.set_major_formatter(FuncFormatter(lambda v, _: (f"{v:g}").replace(".", ",")))


def vn(n: float, d: int = 0) -> str:
    s = f"{n:,.{d}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def chart_by_year():
    df = pd.read_csv(EXP / "agg_by_year.csv", encoding="utf-8-sig")
    fig, ax = plt.subplots(figsize=(7.2, 3.2), dpi=200)
    vals = df["total_amount_vnd"] / 1e9
    bars = ax.bar(df["year"].astype(str), vals, color=BLUE, width=0.62)
    for b, v in zip(bars, vals):
        ax.text(b.get_x() + b.get_width() / 2, v + 0.03, vn(v, 2), ha="center", va="bottom", fontsize=6.5,
                color=TEXT2)
    ax.set_title("Tổng giá trị giao dịch thành công theo năm (tỷ VND)")
    ax.set_ylabel("tỷ VND")
    ax.tick_params(axis="x", labelrotation=45, labelsize=8)
    _style(ax)
    fig.tight_layout()
    fig.savefig(OUT / "chart_by_year.png")
    plt.close(fig)


def chart_top_merchants(n=10):
    df = pd.read_csv(EXP / "agg_by_merchant.csv", encoding="utf-8-sig", dtype={"merchant_name": str})
    top = df.nlargest(n, "total_amount_vnd").iloc[::-1]
    labels = [f"{m[:10]}… ({c})" if len(m) > 10 else f"{m} ({c})" for m, c in zip(top["merchant_name"], top["main_city"])]
    fig, ax = plt.subplots(figsize=(7.2, 3.6), dpi=200)
    vals = top["total_amount_vnd"] / 1e9
    ax.barh(labels, vals, color=BLUE, height=0.6)
    for y, (v, c) in enumerate(zip(vals, top["txn_count"])):
        ax.text(v + vals.max() * 0.01, y, f"{vn(v, 2)} tỷ · {vn(c)} GD", va="center", fontsize=7.5, color=TEXT2)
    ax.set_xlim(0, vals.max() * 1.28)
    ax.set_title(f"Top {n} merchant theo tổng giá trị (tỷ VND)")
    ax.tick_params(axis="y", labelsize=8)
    _style(ax, "x")
    fig.tight_layout()
    fig.savefig(OUT / "chart_top_merchants.png")
    plt.close(fig)


def chart_realtime():
    rows = [json.loads(line) for line in (EVI / "spark_realtime_batches.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()]
    fig, ax = plt.subplots(figsize=(7.2, 2.6), dpi=200)
    x = [str(r["batch_id"]) for r in rows]
    y = [r["input"] for r in rows]
    bars = ax.bar(x, y, color=BLUE, width=0.6)
    for b, v in zip(bars, y):
        ax.text(b.get_x() + b.get_width() / 2, v + 0.15, str(v), ha="center", va="bottom", fontsize=8, color=TEXT2)
    ax.set_title("Demo thời gian thực: số giao dịch mỗi micro-batch Spark (trigger 5 giây)")
    ax.set_xlabel("batch_id")
    ax.set_ylabel("giao dịch")
    ax.set_ylim(0, max(y) * 1.18)
    _style(ax, integer=True)
    fig.tight_layout()
    fig.savefig(OUT / "chart_realtime_batches.png")
    plt.close(fig)


def facts() -> dict:
    load = lambda p: json.loads((EVI / p).read_text(encoding="utf-8"))  # noqa: E731
    f = {
        "producer_full": load("kafka_producer_full.json"),
        "producer_rt": load("kafka_producer_realtime.json"),
        "spark_full_batches": [json.loads(x) for x in (EVI / "spark_stream_batches.jsonl").read_text(
            encoding="utf-8").splitlines() if x.strip()],
        "spark_rt_batches": [json.loads(x) for x in (EVI / "spark_realtime_batches.jsonl").read_text(
            encoding="utf-8").splitlines() if x.strip()],
        "hdfs_manifest": load("hdfs_export_manifest.json"),
        "reconciliation": load("reconciliation.json"),
        "fault": load("fault_injection_result.json"),
        "fault_batches": [json.loads(x) for x in (EVI / "fault_test_batches.jsonl").read_text(
            encoding="utf-8").splitlines() if x.strip()],
        "local_runs": sorted(p.name for p in EVI.glob("local_run_*.json")),
    }
    f["local_run"] = load(f["local_runs"][-1])
    pt = EVI / "pytest_report.txt"
    if pt.exists():
        lines = [x.strip() for x in pt.read_text(encoding="utf-8", errors="replace").splitlines() if x.strip()]
        summ = [x for x in lines if (" passed" in x or " failed" in x) and " in " in x]
        f["pytest_summary"] = summ[-1].strip("= ") if summ else None
    f["agg_by_year"] = pd.read_csv(EXP / "agg_by_year.csv", encoding="utf-8-sig").to_dict("records")
    f["top_merchants"] = pd.read_csv(EXP / "agg_by_merchant.csv", encoding="utf-8-sig", dtype={"merchant_name": str}
                                     ).nlargest(5, "total_amount_vnd").to_dict("records")
    return f


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    chart_by_year()
    chart_top_merchants()
    chart_realtime()
    (OUT / "facts.json").write_text(json.dumps(facts(), ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print("OK", sorted(p.name for p in OUT.iterdir()))
