"""Đối soát CSV cấp cho báo cáo, tùy chọn kiểm tra DAX trên Power BI Desktop."""

import csv
import json
import os
import shutil
import subprocess
from collections import defaultdict
from datetime import date, time
from pathlib import Path

import pytest

from tests.conftest import ROOT


TRANSACTION_COLUMNS = {
    "txn_id", "user_id", "txn_date_iso", "txn_time", "year", "hour",
    "merchant_name", "merchant_city", "merchant_state", "amount_vnd", "has_error",
}
KPI_COLUMNS = {"valid_txn_count", "valid_amount_vnd", "fraud_excluded_count", "generated_at"}


def read_csv(folder, filename, required_columns):
    path = folder / filename
    assert path.is_file(), f"Thiếu tệp xuất {path}. Hãy xuất lại cùng một snapshot."
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        missing = required_columns - set(reader.fieldnames or ())
        assert not missing, f"{filename} thiếu cột: {sorted(missing)}"
        return list(reader)


@pytest.fixture(scope="module")
def exports():
    folder = Path(os.environ.get("POWERBI_EXPORT_DIR", ROOT / "data/exports"))
    if not any(folder.glob("*.csv")) and "POWERBI_EXPORT_DIR" not in os.environ:
        pytest.skip("Chưa có CSV ở data/exports. Chạy pipeline xuất dữ liệu trước.")
    return folder


@pytest.fixture(scope="module")
def transactions(exports):
    return (
        read_csv(exports, "transactions_valid.csv", TRANSACTION_COLUMNS),
        read_csv(exports, "transactions_fraud.csv", TRANSACTION_COLUMNS),
    )


def test_powerbi_csv_contract_and_totals(exports, transactions):
    valid, fraud = transactions
    for rows in (valid, fraud):
        ids = {row["txn_id"] for row in rows}
        assert len(ids) == len(rows) and "" not in ids
        for row in rows:
            txn_date = date.fromisoformat(row["txn_date_iso"])
            txn_time = time.fromisoformat(row["txn_time"])
            assert (int(row["year"]), int(row["hour"])) == (txn_date.year, txn_time.hour)
            assert row["merchant_name"].strip()
            assert row["has_error"].lower() in {"true", "false"}
            int(row["amount_vnd"])
    assert {row["txn_id"] for row in valid}.isdisjoint(row["txn_id"] for row in fraud)

    summary = read_csv(exports, "kpi_summary.csv", KPI_COLUMNS)
    assert len(summary) == 1
    assert summary[0]["generated_at"]
    assert (
        len(valid), sum(int(row["amount_vnd"]) for row in valid), len(fraud),
    ) == tuple(int(summary[0][column]) for column in (
        "valid_txn_count", "valid_amount_vnd", "fraud_excluded_count",
    ))


def period(row, grain):
    iso = row["txn_date_iso"]
    return iso[:{"year": 4, "month": 7, "day": 10}[grain]]


def totals(rows, key):
    grouped = defaultdict(lambda: [0, 0])
    for row in rows:
        values = grouped[key(row)]
        values[0] += 1
        values[1] += int(row["amount_vnd"])
    return {group: tuple(values) for group, values in grouped.items()}


@pytest.mark.parametrize(("filename", "key_column", "grain"), [
    ("agg_by_year.csv", "year", "year"),
    ("agg_by_month.csv", "year_month", "month"),
    ("agg_by_day.csv", "txn_date_iso", "day"),
    ("agg_merchant_by_month.csv", "year_month", "month"),
    ("agg_by_merchant.csv", "merchant_name", None),
])
def test_powerbi_export_breakdowns(exports, transactions, filename, key_column, grain):
    valid, _ = transactions
    by_merchant_month = filename == "agg_merchant_by_month.csv"
    columns = {key_column, "txn_count", "total_amount_vnd"}
    if by_merchant_month:
        columns.add("merchant_name")
    aggregate = read_csv(exports, filename, columns)
    if by_merchant_month:
        actual = {(row["merchant_name"], row[key_column]): (
            int(row["txn_count"]), int(row["total_amount_vnd"]),
        ) for row in aggregate}
        expected = totals(valid, lambda row: (row["merchant_name"], period(row, grain)))
    else:
        actual = {row[key_column]: (int(row["txn_count"]), int(row["total_amount_vnd"]))
                  for row in aggregate}
        expected = totals(valid, lambda row: period(row, grain) if grain else row[key_column])
    assert len(actual) == len(aggregate), f"{filename} có khóa tổng hợp trùng"
    assert actual == expected


LIVE_DAX = r"""
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
$request = ConvertFrom-Json -InputObject ([Console]::In.ReadToEnd())
$desktop = Get-Process PBIDesktop | Select-Object -First 1
$dll = Join-Path (Split-Path $desktop.Path) 'Microsoft.PowerBI.AdomdClient.dll'
[void][Reflection.Assembly]::LoadFrom($dll)
$connection = New-Object Microsoft.AnalysisServices.AdomdClient.AdomdConnection (
    'Data Source=localhost:' + $request.port + ';Connect Timeout=5'
)
try {
    $connection.Open()
    foreach ($query in $request.queries.PSObject.Properties) {
        $command = $connection.CreateCommand()
        $command.CommandTimeout = 60
        $command.CommandText = $query.Value
        $reader = $command.ExecuteReader()
        try {
            while ($reader.Read()) {
                $row = [object[]]::new($reader.FieldCount)
                for ($i = 0; $i -lt $reader.FieldCount; $i++) {
                    if (!$reader.IsDBNull($i)) {
                        $value = $reader.GetValue($i)
                        if ($value -is [datetime]) { $value = $value.ToString('yyyy-MM-dd') }
                        $row[$i] = $value
                    }
                }
                ConvertTo-Json -InputObject @{query=$query.Name; row=$row} -Compress -Depth 4
            }
        } finally { $reader.Dispose() }
    }
} finally { $connection.Dispose() }
"""


def test_powerbi_desktop_matches_exports(transactions):
    """Đọc DAX trên mô hình đang mở. Mở báo cáo và đặt POWERBI_TEST_PORT để chạy."""
    raw_port = os.environ.get("POWERBI_TEST_PORT")
    if not raw_port:
        pytest.skip("Đặt POWERBI_TEST_PORT để đối soát mô hình Power BI Desktop đang mở.")
    assert raw_port.isascii() and raw_port.isdecimal() and 0 < int(raw_port) < 65536
    powershell = shutil.which("powershell.exe")
    assert powershell, "Kiểm tra DAX trực tiếp cần Windows PowerShell và Power BI Desktop."

    values = '"count", [Số giao dịch thành công], "vnd", [Tổng giá trị (VNĐ)]'
    levels = {"year": "Năm", "month": "Tháng / năm", "day": "Ngày"}
    queries = {"kpi": (
        f'EVALUATE ROW({values}, "fraud", [Số giao dịch fraud], "rate", [Tỷ lệ fraud])'
    )}
    for grain, level in levels.items():
        queries[grain] = f"EVALUATE SUMMARIZECOLUMNS('Giao dịch'[Merchant], 'Lịch'[{level}], {values})"
    result = subprocess.run(
        [powershell, "-NoProfile", "-NonInteractive", "-Command", LIVE_DAX],
        input=json.dumps({"port": int(raw_port), "queries": queries}),
        text=True, encoding="utf-8", capture_output=True, timeout=120,
    )
    assert result.returncode == 0, result.stderr
    live = defaultdict(list)
    for line in result.stdout.splitlines():
        record = json.loads(line)
        live[record["query"]].append(record["row"])

    valid, fraud = transactions
    assert len(live["kpi"]) == 1
    count, amount, fraud_count, fraud_rate = live["kpi"][0]
    assert (count, amount, fraud_count) == (len(valid), sum(int(r["amount_vnd"]) for r in valid), len(fraud))
    assert fraud_rate == pytest.approx(len(fraud) / (len(valid) + len(fraud)))
    for grain in levels:
        expected = totals(valid, lambda row: (row["merchant_name"], period(row, grain)))
        actual = {(merchant, str(key)): (count, amount)
                  for merchant, key, count, amount in live[grain]}
        assert len(actual) == len(live[grain]), f"Mô hình Power BI có khóa trùng ở cấp {grain}"
        assert actual == expected, f"Số liệu Power BI lệch CSV ở cấp merchant × {grain}"
