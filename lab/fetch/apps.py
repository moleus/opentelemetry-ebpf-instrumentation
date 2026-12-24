#!/usr/bin/env python3
"""Prints the manifests. Three brokers on one node, one consumer per client library on the other."""
import json
import os

KAFKA = "apache/kafka:" + os.environ["KAFKA"]
RATE = os.environ["RATE"]
CLIENTS = ["rdold", "rdnew", "java", "sarama", "kafkago", "franz"]
BOOT = "kafka-0.kafka.kafka.svc.cluster.local:9092"


def meta(name, ns=None):
    return {"name": name, **({"namespace": ns} if ns else {})}


def deploy(ns, name, image, command):
    return {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta(name, ns), "spec": {
        "selector": {"matchLabels": {"app": name}}, "template": {"metadata": {"labels": {"app": name}}, "spec": {
            "nodeSelector": {"role": "apps"}, "enableServiceLinks": False,
            "containers": [{"name": "app", "image": image, "imagePullPolicy": "IfNotPresent", "command": command,
                            "env": [{"name": "KAFKA_HEAP_OPTS", "value": "-Xms64m -Xmx128m"}]}]}}}}


def consumer(c):
    topic = "orders-" + c
    if c == "rdold":
        return deploy("billing", c, "edenhill/kcat:1.7.1",
                      ["sh", "-c", f"exec kcat -q -b {BOOT} -X client.id={c} -G group-{c} {topic} >/dev/null"])
    if c == "rdnew":
        return deploy("billing", c, "lab.local/load:1", ["python", "/app.py", "consume", topic])
    if c == "java":
        return deploy("billing", c, KAFKA, ["sh", "-c",
                      f"exec /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server {BOOT} --topic {topic} "
                      f"--group group-{c} --consumer-property client.id={c} >/dev/null"])
    return deploy("billing", c, "lab.local/load:1", ["/load", c, topic])


env = {
    "KAFKA_PROCESS_ROLES": "broker,controller",
    "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
    "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
    "KAFKA_CONTROLLER_QUORUM_VOTERS": ",".join(f"{i + 1}@kafka-{i}.kafka.kafka.svc.cluster.local:9093" for i in range(3)),
    "KAFKA_DEFAULT_REPLICATION_FACTOR": "3",
    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "3",
    "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
    "KAFKA_HEAP_OPTS": "-Xms256m -Xmx384m",
    # The request log is the ground truth: one line per request with its topics and the response sizes.
    "KAFKA_LOG4J_LOGGERS": "kafka.request.logger=DEBUG",
}
items = [{"apiVersion": "v1", "kind": "Namespace", "metadata": meta(n)} for n in ("kafka", "shop", "billing")]
items.append({"apiVersion": "v1", "kind": "Service", "metadata": meta("kafka", "kafka"), "spec": {
    "clusterIP": "None", "publishNotReadyAddresses": True, "selector": {"app": "kafka"},
    "ports": [{"port": 9092, "name": "client"}, {"port": 9093, "name": "controller"}]}})
items.append({"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": meta("kafka", "kafka"), "spec": {
    "serviceName": "kafka", "replicas": 3, "podManagementPolicy": "Parallel",
    "selector": {"matchLabels": {"app": "kafka"}}, "template": {"metadata": {"labels": {"app": "kafka"}}, "spec": {
        "nodeSelector": {"role": "kafka"}, "enableServiceLinks": False,
        "containers": [{"name": "kafka", "image": KAFKA, "command": ["sh", "-c"], "args": [
            "export KAFKA_NODE_ID=$((${HOSTNAME##*-} + 1))\n"
            "export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://$HOSTNAME.kafka.kafka.svc.cluster.local:9092\n"
            "exec /etc/kafka/docker/run\n"],
            "env": [{"name": k, "value": v} for k, v in env.items()],
            "readinessProbe": {"tcpSocket": {"port": 9092}, "periodSeconds": 5}}]}}}})
items.append(deploy("shop", "writer", "lab.local/load:1",
                    ["python", "/app.py", "produce", RATE] + ["orders-" + c for c in CLIENTS]))
items += [consumer(c) for c in CLIENTS]
print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}))
