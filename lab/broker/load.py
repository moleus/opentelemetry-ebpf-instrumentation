"""Small requests over TLS: produce RATE TOPIC (acks=all, one message a time) or consume TOPIC GROUP."""
import sys
import time

from confluent_kafka import Consumer, Producer

CONF = {"bootstrap.servers": "kafka-0.kafka.kafka.svc.cluster.local:9094", "security.protocol": "ssl",
        "enable.ssl.certificate.verification": False}

if sys.argv[1] == "consume":
    c = Consumer({**CONF, "group.id": sys.argv[3], "client.id": sys.argv[3]})
    c.subscribe([sys.argv[2]])
    while True:
        c.poll(1.0)

rate, topic = float(sys.argv[2]), sys.argv[3]
p = Producer({**CONF, "acks": "all", "linger.ms": 0})
due = time.monotonic()
while True:
    try:
        p.produce(topic, b"x" * 100)
    except BufferError:
        p.poll(0.1)
    p.poll(0)
    due += 1 / rate
    time.sleep(max(0, due - time.monotonic()))
