"""Kiểm thử tích hợp với dịch vụ thật — tự SKIP nếu dịch vụ không chạy (không giả lập thành công)."""
import json
import os
import time
import uuid

import pytest

from src.common.config import load_config
from tests.conftest import port_open

CFG = load_config()


@pytest.mark.skipif(not port_open("localhost", 9870), reason="WebHDFS localhost:9870 không chạy")
def test_hdfs_webhdfs_roundtrip():
    from src.storage.adapters import HdfsStorage

    s = CFG["storage"]
    st = HdfsStorage(s["webhdfs_url"], s["hdfs_root"] + "/_tests")
    rel = f"roundtrip/{uuid.uuid4().hex}.csv"
    st.write_bytes(rel, b"a,b\n1,2\n")
    assert st.read_bytes(rel) == b"a,b\n1,2\n"
    assert rel.split("/")[-1] in [f.split("/")[-1] for f in st.list_files("roundtrip", ".csv")]


@pytest.mark.skipif(not port_open("localhost", 9092), reason="Kafka localhost:9092 không chạy")
def test_kafka_produce_consume(make_msg):
    from kafka import KafkaConsumer
    from kafka.admin import KafkaAdminClient, NewTopic

    from src.ingestion.producer import KafkaSink

    topic = f"cc-test-{uuid.uuid4().hex[:8]}"
    admin = KafkaAdminClient(bootstrap_servers="localhost:9092")
    admin.create_topics([NewTopic(topic, 1, 1)])
    try:
        sink = KafkaSink("localhost:9092", topic)
        sent = [make_msg(txn_id=f"K{i}") for i in range(5)]
        for m in sent:
            sink.send(m)
        sink.close()
        consumer = KafkaConsumer(topic, bootstrap_servers="localhost:9092", auto_offset_reset="earliest",
                                 consumer_timeout_ms=10000, group_id=f"g-{topic}")
        got = [(r.key.decode(), json.loads(r.value)) for r in consumer]
        consumer.close()
        assert [k for k, _ in got] == [m["txn_id"] for m in sent]
        assert got[0][1]["amount"] == "$134.09"
    finally:
        # Chỉ xóa topic tạm do chính test tạo. Trên Windows, xóa topic làm broker tự tắt (KAFKA-1194:
        # không đổi tên được thư mục segment đang mở) -> giữ lại topic tạm.
        if os.name != "nt":
            admin.delete_topics([topic])
        admin.close()
        time.sleep(0.5)
