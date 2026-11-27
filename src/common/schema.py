"""Hằng số schema dùng chung — phải khớp với contracts/ (DATA_CONTRACT.md, *.schema.json)."""

CONTRACT_VERSION = "1.0.0"

# Cột bắt buộc trong CSV nguồn (IBM synthetic credit card transactions / TabFormer).
SOURCE_COLUMNS = [
    "User", "Card", "Year", "Month", "Day", "Time", "Amount", "Use Chip",
    "Merchant Name", "Merchant City", "Merchant State", "Zip", "MCC", "Errors?", "Is Fraud?",
]

# Ánh xạ cột CSV -> trường message Kafka (snake_case, giá trị giữ nguyên dạng chuỗi).
SOURCE_TO_MESSAGE = {
    "User": "user",
    "Card": "card",
    "Year": "year",
    "Month": "month",
    "Day": "day",
    "Time": "time",
    "Amount": "amount",
    "Use Chip": "use_chip",
    "Merchant Name": "merchant_name",
    "Merchant City": "merchant_city",
    "Merchant State": "merchant_state",
    "Zip": "zip",
    "MCC": "mcc",
    "Errors?": "errors",
    "Is Fraud?": "is_fraud",
}

MESSAGE_FIELDS = ["schema_version", "txn_id", "source_row", *SOURCE_TO_MESSAGE.values(), "produced_at"]

REQUIRED_MESSAGE_FIELDS = [
    "txn_id", "user", "card", "year", "month", "day", "time", "amount", "merchant_name", "is_fraud",
]

# Schema bản ghi sau xử lý (valid & fraud dùng chung; rejected có thêm reject_reason + raw_json).
PROCESSED_COLUMNS = [
    "txn_id", "source_row", "user_id", "card_id", "card_key",
    "txn_date", "txn_time", "txn_date_iso", "txn_timestamp",
    "year", "month", "day", "hour", "weekday",
    "merchant_name", "merchant_city", "merchant_state", "zip", "mcc", "use_chip",
    "errors", "has_error", "is_refund", "is_fraud",
    "amount_usd", "fx_rate", "fx_source", "fx_rate_at", "amount_vnd",
    "processed_at",
]

REJECTED_COLUMNS = ["txn_id", "source_row", "reject_reason", "raw_json", "processed_at"]

FRAUD_TRUE = {"yes", "y", "true", "1"}
FRAUD_FALSE = {"no", "n", "false", "0"}
