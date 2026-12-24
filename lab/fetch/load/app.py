"""A librdkafka consumer (argument: consume TOPIC) or a constant-rate producer (argument: produce RATE TOPIC...)."""
import os
import sys
import time

from confluent_kafka import Consumer, Producer

BROKER = "kafka-0.kafka.kafka.svc.cluster.local:9092"

TLS = {"security.protocol": "ssl", "enable.ssl.certificate.verification": False} if os.environ.get("TLS") else {}

if sys.argv[1] == "consume":
    BROKER = os.environ.get("BROKER", BROKER)
    c = Consumer({**TLS, "bootstrap.servers": BROKER, "group.id": "group-rdnew", "client.id": "rdnew"})
    c.subscribe(sys.argv[2:])
    while True:
        c.poll(1.0)

if sys.argv[1] == "write":
    name, acks, size = sys.argv[2], sys.argv[3], int(sys.argv[4])
    conf = {**TLS, "bootstrap.servers": os.environ.get("BROKER", BROKER), "client.id": name, "linger.ms": 0}
    # acks "tx" is a transactional producer, "z" a compressing one.
    if acks == "tx":
        conf["transactional.id"] = name
    elif acks == "z":
        conf["compression.type"] = "lz4"
    else:
        conf["acks"] = int(acks)
    p = Producer(conf)
    if acks == "tx":
        p.init_transactions()
    while True:
        if acks == "tx":
            p.begin_transaction()
        p.produce("orders-" + name, b"x" * size)
        p.poll(0)
        if acks == "tx":
            p.commit_transaction()
        time.sleep(0.1)

rate, topics = float(sys.argv[2]), sys.argv[3:]
p = Producer({"bootstrap.servers": BROKER, "client.id": "writer", "linger.ms": 0})
# Above 100 messages per second, send in ten-millisecond bursts.
burst = max(1, int(rate / 100))
due = time.monotonic()
while True:
    for _ in range(burst):
        for t in topics:
            try:
                p.produce(t, b"x" * 200)
            except BufferError:
                p.poll(0.1)
    p.poll(0)
    due += burst / rate
    time.sleep(max(0, due - time.monotonic()))
