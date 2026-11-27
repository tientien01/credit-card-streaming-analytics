import random

import pytest

from src.common.schema import SOURCE_COLUMNS
from src.ingestion.csv_reader import SourceSchemaError, iter_messages
from src.ingestion.producer import stream_messages

HEADER = ",".join(SOURCE_COLUMNS)
ROW = '0,0,2002,9,1,06:21,$134.09,Swipe Transaction,352,La Verne,CA,91750.0,5300,,No'


def write_csv(tmp_path, lines):
    p = tmp_path / "t.csv"
    p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return p


def test_iter_messages_maps_fields(tmp_path):
    p = write_csv(tmp_path, [HEADER, ROW, ROW.replace("06:21", "07:00")])
    msgs = list(iter_messages(p))
    assert len(msgs) == 2
    assert msgs[0]["txn_id"] == "U0-C0-R000001" and msgs[1]["source_row"] == 2
    assert msgs[0]["amount"] == "$134.09" and msgs[0]["merchant_city"] == "La Verne"
    assert msgs[0]["is_fraud"] == "No" and "produced_at" in msgs[0]


def test_iter_messages_start_and_limit(tmp_path):
    p = write_csv(tmp_path, [HEADER] + [ROW] * 5)
    msgs = list(iter_messages(p, start_row=2, max_records=2))
    assert [m["source_row"] for m in msgs] == [2, 3]


def test_missing_column_fails_fast(tmp_path):
    p = write_csv(tmp_path, ["User,Card,Amount", "0,0,$1"])
    with pytest.raises(SourceSchemaError):
        list(iter_messages(p))


def test_extra_columns_flagged(tmp_path):
    p = write_csv(tmp_path, [HEADER, ROW + ",EXTRA"])
    assert list(iter_messages(p))[0]["_extra_fields"] == 1


class ListSink:
    def __init__(self):
        self.items = []

    def send(self, m):
        self.items.append(m)


def test_interval_within_bounds():
    waits = []
    sink = ListSink()
    stats = stream_messages(({"txn_id": str(i)} for i in range(50)), sink, 1.0, 5.0,
                            random.Random(1), sleep=waits.append, log_every=0)
    assert len(sink.items) == 50 and len(waits) == 49  # không nghỉ trước message đầu
    assert all(1.0 <= w <= 5.0 for w in waits)
    assert stats["planned_wait_min_sec"] >= 1.0 and stats["planned_wait_max_sec"] <= 5.0


def test_zero_interval_and_validation():
    waits = []
    stream_messages(({"txn_id": "a"} for _ in range(3)), ListSink(), 0, 0, sleep=waits.append)
    assert waits == []
    with pytest.raises(ValueError):
        stream_messages([], ListSink(), 5, 1)
