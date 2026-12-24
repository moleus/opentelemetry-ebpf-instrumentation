#!/usr/bin/env python3
"""Prints the manifests. Three brokers on one node, one consumer per client library on the other."""
import json
import os

KAFKA = "apache/kafka:" + os.environ["KAFKA"]
RATE = os.environ["RATE"]
CLIENTS = os.environ["CLIENTS"].split()
# Producers are named <library>-w<acks>: acks 0 gets no response, acks 1 does.
WRITERS = os.environ.get("WRITERS", "").split()
SIZE = os.environ.get("SIZE", "1")
# MULTI: every consumer reads two topics.
MULTI = bool(os.environ.get("MULTI"))
TLS = os.environ.get("TLS") == "1"
BOOT = "kafka-0.kafka.kafka.svc.cluster.local:" + ("9094" if TLS else "9092")


KCAT = "-X security.protocol=ssl -X enable.ssl.certificate.verification=false" if TLS else ""
JAVA = ("--consumer-property security.protocol=SSL --consumer-property ssl.truststore.type=PEM "
        "--consumer-property ssl.truststore.location=/certs/ca.pem "
        "--consumer-property ssl.endpoint.identification.algorithm=") if TLS else ""


def meta(name, ns=None):
    return {"name": name, **({"namespace": ns} if ns else {})}


def deploy(ns, name, image, command):
    return {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta(name, ns), "spec": {
        "selector": {"matchLabels": {"app": name}}, "template": {"metadata": {"labels": {"app": name}}, "spec": {
            "nodeSelector": {"role": "apps"}, "enableServiceLinks": False,
            "containers": [{"name": "app", "image": image, "imagePullPolicy": "IfNotPresent", "command": command,
                            "env": [{"name": "KAFKA_HEAP_OPTS", "value": "-Xms64m -Xmx128m"}]}]}}}}


def tls_env(d):
    spec = d["spec"]["template"]["spec"]
    if TLS:
        spec["containers"][0]["env"] += [{"name": "BROKER", "value": BOOT}, {"name": "TLS", "value": "1"}]
        spec["containers"][0]["volumeMounts"] = [{"name": "certs", "mountPath": "/certs"}]
        spec["volumes"] = [{"name": "certs", "secret": {"secretName": "kafka-tls"}}]
    return d


def consumer(c):
    return tls_env(plain_consumer(c))


def plain_consumer(c):
    topic = "orders-" + c
    if c == "rdold":
        return deploy("billing", c, "edenhill/kcat:1.7.1",
                      ["sh", "-c", f"exec kcat -q -b {BOOT} {KCAT} -X client.id={c} -G group-{c} {topic} {topic + '-2' if MULTI else ''} >/dev/null"])
    if c == "rdnew":
        return deploy("billing", c, "lab.local/load:1", ["python", "/app.py", "consume", topic] + ([topic + "-2"] if MULTI else []))
    if c == "java":
        return deploy("billing", c, KAFKA, ["sh", "-c",
                      f"exec /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server {BOOT} --topic {topic} "
                      f"--group group-{c} --consumer-property client.id={c} {JAVA} {os.environ.get('JAVA_EXTRA', '')} >/dev/null"])
    return deploy("billing", c, "lab.local/load:1", ["/load", c, topic] + ([topic + "-2"] if MULTI else []))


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
# The listener is named TLS, not SSL: the image demands keystore files for a listener that is called SSL.
if TLS:
    env["KAFKA_LISTENERS"] += ",TLS://:9094"
    env["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"] += ",TLS:SSL"
    env.update({"KAFKA_SSL_KEYSTORE_TYPE": "PEM", "KAFKA_SSL_KEYSTORE_LOCATION": "/certs/keystore.pem",
                "KAFKA_SSL_TRUSTSTORE_TYPE": "PEM", "KAFKA_SSL_TRUSTSTORE_LOCATION": "/certs/ca.pem"})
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
            + ("export KAFKA_ADVERTISED_LISTENERS=$KAFKA_ADVERTISED_LISTENERS,TLS://$HOSTNAME.kafka.kafka.svc.cluster.local:9094\n" if TLS else "")
            + "exec /etc/kafka/docker/run\n"],
            "env": [{"name": k, "value": v} for k, v in env.items()],
            "readinessProbe": {"tcpSocket": {"port": 9092}, "periodSeconds": 5}}]}}}})
if TLS:
    pod = items[-1]["spec"]["template"]["spec"]
    pod["containers"][0]["volumeMounts"] = [{"name": "certs", "mountPath": "/certs"}]
    pod["volumes"] = [{"name": "certs", "secret": {"secretName": "kafka-tls"}}]
if CLIENTS:
    items.append(deploy("shop", "writer", "lab.local/load:1",
                        ["python", "/app.py", "produce", RATE] + ["orders-" + c + s for c in CLIENTS for s in (("", "-2") if MULTI else ("",))]))
items += [consumer(c) for c in CLIENTS]


def writer(name):
    lib, acks = name.split("-w")
    command = (["python", "/app.py", "write", name, acks, SIZE] if lib == "rd"
               else ["/load", name, "orders-" + name, SIZE])
    return tls_env(deploy("shop", name, "lab.local/load:1", command))


items += [writer(w) for w in WRITERS]
print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}))
