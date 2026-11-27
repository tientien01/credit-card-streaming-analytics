import pytest

from src.processing.transform import (FRAUD, REJECTED, VALID, RecordError, normalize_message, parse_amount,
                                      parse_fraud_flag)

RATE = 25000.0


def run(msg):
    return normalize_message(msg, RATE, "manual", "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:01+00:00")


@pytest.mark.parametrize("raw,expected", [("$134.09", 134.09), ("$-473.00", -473.0), ("-$5", -5.0),
                                          ("12", 12.0), (" $0.50 ", 0.5)])
def test_parse_amount(raw, expected):
    assert parse_amount(raw) == expected


@pytest.mark.parametrize("raw", ["", "abc", "$1,000.00", "$$5", None])
def test_parse_amount_invalid(raw):
    with pytest.raises(RecordError):
        parse_amount(raw)


def test_fraud_flag_variants():
    assert parse_fraud_flag("Yes") and parse_fraud_flag("true") and not parse_fraud_flag("No")
    with pytest.raises(RecordError):
        parse_fraud_flag("maybe")


def test_valid_record_formats(make_msg):
    status, r = run(make_msg())
    assert status == VALID
    assert r["txn_date"] == "01/09/2002" and r["txn_time"] == "06:21:00"
    assert r["txn_date_iso"] == "2002-09-01" and r["weekday"] == "Sun"
    assert r["amount_usd"] == 134.09 and r["amount_vnd"] == round(134.09 * RATE)
    assert r["zip"] == "91750" and r["card_key"] == "0-0"
    assert r["is_fraud"] is False and r["has_error"] is False and r["is_refund"] is False


def test_fraud_goes_to_fraud(make_msg):
    status, r = run(make_msg(is_fraud="Yes"))
    assert status == FRAUD and r["is_fraud"] is True


def test_refund_and_error_kept_as_valid(make_msg):
    status, r = run(make_msg(amount="$-77.00", errors="Insufficient Balance"))
    assert status == VALID and r["is_refund"] and r["has_error"] and r["amount_vnd"] < 0


@pytest.mark.parametrize("over,reason", [
    ({"amount": "abc"}, "invalid_amount"),
    ({"month": "13"}, "invalid_datetime"),
    ({"day": "31", "month": "2"}, "invalid_datetime"),
    ({"time": "25:00"}, "invalid_datetime"),
    ({"time": "6h21"}, "invalid_time"),
    ({"merchant_name": ""}, "missing_fields"),
    ({"is_fraud": "?"}, "invalid_fraud_flag"),
    ({"user": "x"}, "invalid_user"),
    ({"_extra_fields": 2}, "column_count_mismatch"),
])
def test_rejected_reasons(make_msg, over, reason):
    status, r = run(make_msg(**over))
    assert status == REJECTED
    assert r["reject_reason"].startswith(reason)
    assert r["raw_json"]


def test_non_dict_rejected():
    status, r = run("not a dict")
    assert status == REJECTED and r["reject_reason"] == "not_an_object"
