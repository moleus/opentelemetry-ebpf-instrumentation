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
    c.subscribe([sys.argv[2]])
    while True:
        c.poll(1.0)

if sys.argv[1] == "write":
    name, acks, size = sys.argv[2], sys.argv[3], int(sys.argv[4])
    p = Producer({**TLS, "bootstrap.servers": os.environ.get("BROKER", BROKER), "client.id": name, "acks": int(acks),
                  "linger.ms": 0})
    while True:
        p.produce("orders-" + name, b"x" * size)
        p.poll(0)
        time.sleep(0.1)

rate, topics = float(sys.argv[2]), sys.argv[3:]
p = Producer({"bootstrap.servers": BROKER, "client.id": "writer", "linger.ms": 0})
due = time.monotonic()
while True:
    for t in topics:
        p.produce(t, b"x" * 200)
    p.poll(0)
    due += 1 / rate
    time.sleep(max(0, due - time.monotonic()))
