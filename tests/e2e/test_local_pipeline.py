"""E2E chế độ local trên 2.000 dòng đầu của dataset thật (bỏ qua nếu chưa tải dataset)."""
import pandas as pd
import pytest

from src.common.config import load_config, resolve_path

CSV = resolve_path(load_config()["dataset"]["csv_path"])


@pytest.mark.skipif(not CSV.exists(), reason="Chưa tải dataset vào data/raw/")
def test_local_end_to_end(tmp_path, monkeypatch):
    import scripts.run_local_pipeline as runner

    monkeypatch.setattr(runner, "resolve_path", lambda p: tmp_path / p if str(p).startswith(
        ("data/stream", "deliverables")) else resolve_path(p))
    rep = runner.main(["--max-records", "2000", "--fx-rate", "25000", "--export-dir", str(tmp_path / "exp")])

    raw = pd.read_csv(CSV, dtype=str, nrows=2000, keep_default_na=False)
    amt = raw["Amount"].str.replace("$", "", regex=False).astype(float)
    nonfraud = raw["Is Fraud?"] == "No"
    p = rep["processing"]
    assert p["input_messages"] == 2000
    assert p["valid"] == int(nonfraud.sum()) and p["fraud_excluded"] == int((~nonfraud).sum())
    assert p["valid_amount_usd"] == pytest.approx(round(amt[nonfraud].sum(), 2))
    assert rep["analytics"]["reconciliation"]["all_ok"]
    by_year = pd.read_csv(tmp_path / "exp" / "agg_by_year.csv", encoding="utf-8-sig")
    assert by_year["txn_count"].sum() == p["valid"]
