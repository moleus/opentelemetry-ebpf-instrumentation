#!/usr/bin/env python3
"""One window: the agent's messaging counters against the broker request log and the log end offsets."""
import collections
import datetime
import json
import os
import re
import subprocess
import sys
import time
import urllib.request

WINDOW = int(os.environ.get("WINDOW", "120"))
CLIENTS = os.environ["CLIENTS"].split()
WRITERS = os.environ.get("WRITERS", "").split()
SUFFIXES = ["", "-2"] if os.environ.get("MULTI") else [""]
BROKERS = ["kafka-0", "kafka-1", "kafka-2"]


def sh(*args):
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout


def tool(script, *args):
    return sh("kubectl", "-n", "kafka", "exec", "kafka-0", "--", "/opt/kafka/bin/" + script,
              "--bootstrap-server", "kafka-0.kafka.kafka.svc.cluster.local:9092", *args)


def offsets():
    total = collections.Counter()
    for line in tool("kafka-get-offsets.sh", "--topic", "orders-.*", "--time", "-1").split():
        topic, _, offset = line.rsplit(":", 2)
        total[topic] += int(offset)
    return total


def metrics():
    nodes = sh("kubectl", "get", "nodes", "-o",
               "jsonpath={.items[*].status.addresses[?(@.type=='InternalIP')].address}").split()
    out = collections.Counter()
    for n in nodes:
        text = urllib.request.urlopen(f"http://{n}:9465/metrics", timeout=20).read().decode()
        for line in text.splitlines():
            m = re.match(r"messaging_(process|client_operation)_duration_seconds_count\{(.*)\} (\S+)$", line)
            if not m:
                continue
            labels = dict(re.findall(r'(\w+)="((?:[^"\\]|\\.)*)"', m.group(2)))
            out[(m.group(1), labels.get("k8s_owner_name", "-"), labels.get("messaging_destination_name", "-"),
                 labels.get("messaging_consumer_group_name", ""))] += float(m.group(3))
    return out


def now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def main(name):
    ids = dict((tid, t) for t, tid in re.findall(r"Topic: (\S+)\s+TopicId: (\S+)", tool("kafka-topics.sh", "--describe")))
    o0, m0, t0 = offsets(), metrics(), now()
    time.sleep(WINDOW)
    t1, m1, o1 = now(), metrics(), offsets()

    # client id -> [all Fetch requests, requests that list the topic, responses with records for it]
    wire = collections.defaultdict(lambda: [0, 0, 0])
    versions = collections.defaultdict(set)
    produced = collections.Counter()
    for b in BROKERS:
        with subprocess.Popen(["kubectl", "-n", "kafka", "logs", b, "--timestamps", "--since-time=" + t0[:19] + "Z"],
                              stdout=subprocess.PIPE, text=True) as p:
            for line in p.stdout:
                stamp, _, rest = line.partition(" ")
                if "Completed request:" not in rest or not t0[:23] <= stamp[:23] <= t1[:23]:
                    continue
                j, _ = json.JSONDecoder().raw_decode(rest[rest.index("Completed request:") + 18:])
                head = j["requestHeader"]
                client = head.get("clientId")
                if head.get("requestApiKeyName") == "PRODUCE" and client in WRITERS + ["writer"]:
                    produced[client] += 1
                if head.get("requestApiKeyName") != "FETCH" or client not in CLIENTS:
                    continue
                for suffix in SUFFIXES:
                    topic = "orders-" + client + suffix
                    is_topic = lambda t: t.get("topic") == topic or ids.get(t.get("topicId")) == topic
                    w = wire[client + suffix]
                    w[0] += 1
                    w[1] += any(is_topic(t) for t in j["request"].get("topics", []))
                    w[2] += any(part.get("recordsSizeInBytes", 0) > 0
                                for t in j.get("response", {}).get("responses", []) if is_topic(t)
                                for part in t.get("partitions", []))
                versions[client].add(head["requestApiVersion"])

    delta = {k: m1[k] - m0[k] for k in m1}
    total = collections.Counter()
    for (kind, owner, topic, _), n in delta.items():
        total[(kind, owner, topic)] += n
    print(f"\n### window {name}, {WINDOW} s, {t0} .. {t1}")
    print("| client | Fetch ver | records written | Fetch requests | with the topic | with records | agent, client side | agent, broker side |")
    print("|---|---|---|---|---|---|---|---|")
    for c, suffix in [(c, s) for c in CLIENTS for s in SUFFIXES]:
        topic = "orders-" + c + suffix
        w = wire[c + suffix]
        print(f"| {c}{suffix} | {sorted(versions[c])} | {o1[topic] - o0[topic]} | {w[0]} | {w[1]} | {w[2]} "
              f"| {total[('process', c, topic)]:.0f} | {total[('process', 'kafka', topic)]:.0f} |")
    print("\n| producer | Produce requests | agent, client side | agent, broker side |\n|---|---|---|---|")
    print(f"| (load writer) | {produced['writer']} | | |")
    for c in WRITERS:
        print(f"| {c} | {produced[c]} | {total[('client_operation', c, 'orders-' + c)]:.0f} | {total[('client_operation', 'kafka', 'orders-' + c)]:.0f} |")
    print("\nall agent series that grew (kind, owner, topic, group: count)")
    for k in sorted(delta):
        if delta[k]:
            print(" ", *k, f"{delta[k]:.0f}")


main(sys.argv[1])
