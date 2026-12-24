#!/usr/bin/env python3
"""The price of obi-agent on the nodes of Kafka brokers: one cluster, one variable a step.

Environment: STEPS (letters, in order), WINDOW, WARMUP, IMAGE. A: no agent. B: agent without its Java agent.
C: the agent removed, its Java agent left in the running brokers. D: agent with its Java agent.
E: agent with the brokers excluded from discovery. Brokers restart before every step except C.
"""
import collections
import json
import os
import re
import subprocess
import time
import urllib.request

WINDOW = int(os.environ.get("WINDOW", "240"))
WARMUP = int(os.environ.get("WARMUP", "90"))
IMAGE = os.environ["IMAGE"]
STEPS = os.environ["STEPS"].split()
BROKERS = ["kafka-0", "kafka-1", "kafka-2"]
TOPICS = ["orders-%d" % i for i in range(4)]
BOOT = "kafka-0.kafka.kafka.svc.cluster.local:9092"
REQUESTS = ["Produce", "FetchConsumer", "FetchFollower"]
PHASES = ["TotalTimeMs", "RequestQueueTimeMs", "LocalTimeMs", "RemoteTimeMs", "ResponseQueueTimeMs",
          "ResponseSendTimeMs"]


def sh(*args, stdin=None, check=True):
    return subprocess.run(args, check=check, capture_output=True, text=True, input=stdin).stdout


def k(*args, **kw):
    return sh("kubectl", *args, **kw)


def apply(items):
    k("apply", "-f", "-", stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": items}))


def broker(pod, command):
    # The tools must not inherit the broker's JMX port and GC log.
    return k("-n", "kafka", "exec", pod, "--", "env", "-u", "JMX_PORT", "-u", "KAFKA_JMX_PORT", "-u",
             "KAFKA_OPTS", "KAFKA_HEAP_OPTS=-Xmx128m", "sh", "-c", command)


def wait_brokers():
    k("-n", "kafka", "rollout", "status", "statefulset/kafka", "--timeout=420s")
    for _ in range(90):
        try:
            out = broker("kafka-0", f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server {BOOT} "
                                    "--describe --under-replicated-partitions")
            if not out.strip():
                return
        except subprocess.CalledProcessError:
            pass
        time.sleep(2)
    raise SystemExit("partitions stayed under-replicated")


def restart_brokers():
    # The container restarts in the same pod, so the logs on the volume stay; the JVM is new.
    for b in BROKERS:
        before = k("-n", "kafka", "get", "pod", b, "-o", "jsonpath={.status.containerStatuses[0].restartCount}")
        k("-n", "kafka", "exec", b, "--", "sh", "-c", "kill 1")
        for _ in range(120):
            now = k("-n", "kafka", "get", "pod", b, "-o", "jsonpath={.status.containerStatuses[0].restartCount}")
            if now != before:
                break
            time.sleep(1)
        k("-n", "kafka", "wait", "--for=condition=Ready", "pod/" + b, "--timeout=300s")
        wait_brokers()


def cluster():
    meta = lambda name, ns="kafka": {"name": name, "namespace": ns}
    env = {
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093,TLS://:9094",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,TLS:SSL",
        "KAFKA_INTER_BROKER_LISTENER_NAME": "TLS",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": ",".join(
            f"{i + 1}@kafka-{i}.kafka.kafka.svc.cluster.local:9093" for i in range(3)),
        "KAFKA_DEFAULT_REPLICATION_FACTOR": "3",
        "KAFKA_MIN_INSYNC_REPLICAS": "2",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "3",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
        "KAFKA_HEAP_OPTS": "-Xms1g -Xmx1g",
        "KAFKA_LOG_DIRS": "/data/logs",
        "KAFKA_LOG_RETENTION_BYTES": "33554432",
        "KAFKA_LOG_SEGMENT_BYTES": "16777216",
        "KAFKA_SSL_KEYSTORE_TYPE": "PEM", "KAFKA_SSL_KEYSTORE_LOCATION": "/certs/keystore.pem",
        "KAFKA_SSL_TRUSTSTORE_TYPE": "PEM", "KAFKA_SSL_TRUSTSTORE_LOCATION": "/certs/ca.pem",
        "KAFKA_JMX_PORT": "9999",
        "KAFKA_JMX_OPTS": "-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.authenticate=false "
                          "-Dcom.sun.management.jmxremote.ssl=false -Djava.rmi.server.hostname=127.0.0.1",
        "KAFKA_OPTS": "-Xlog:gc:file=/data/gc.log:utctime",
    }
    start = ("export KAFKA_NODE_ID=$((${HOSTNAME##*-} + 1))\n"
             "export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://$HOSTNAME.kafka.kafka.svc.cluster.local:9092,"
             "TLS://$HOSTNAME.kafka.kafka.svc.cluster.local:9094\n"
             "exec /etc/kafka/docker/run\n")
    apply([{"apiVersion": "v1", "kind": "Service", "metadata": meta("kafka"), "spec": {
        "clusterIP": "None", "publishNotReadyAddresses": True, "selector": {"app": "kafka"},
        "ports": [{"port": 9092, "name": "client"}, {"port": 9093, "name": "controller"},
                  {"port": 9094, "name": "tls"}]}},
        {"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": meta("kafka"), "spec": {
            "serviceName": "kafka", "replicas": 3, "podManagementPolicy": "Parallel",
            "selector": {"matchLabels": {"app": "kafka"}}, "template": {"metadata": {"labels": {"app": "kafka"}}, "spec": {
                "nodeSelector": {"role": "kafka"}, "enableServiceLinks": False,
                "securityContext": {"fsGroup": 1000},
                "containers": [{"name": "kafka", "image": "apache/kafka:4.3.0", "command": ["sh", "-c"], "args": [start],
                                "env": [{"name": n, "value": v} for n, v in env.items()],
                                "readinessProbe": {"tcpSocket": {"port": 9092}, "periodSeconds": 5},
                                "volumeMounts": [{"name": "certs", "mountPath": "/certs"},
                                                 {"name": "data", "mountPath": "/data"}]}],
                "volumes": [{"name": "certs", "secret": {"secretName": "kafka-tls"}},
                            {"name": "data", "emptyDir": {}}]}}}}])
    wait_brokers()
    for t in TOPICS:
        broker("kafka-0", f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server {BOOT} --create --topic {t} "
                          "--partitions 6 --replication-factor 3")


def clients():
    def deploy(name, ns, args):
        return {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": name, "namespace": ns}, "spec": {
            "selector": {"matchLabels": {"app": name}}, "template": {"metadata": {"labels": {"app": name}}, "spec": {
                "nodeSelector": {"role": "apps"}, "containers": [{
                    "name": "app", "image": "lab.local/load:1", "imagePullPolicy": "Never",
                    "command": ["python", "/lab/load.py"] + args,
                    "volumeMounts": [{"name": "lab", "mountPath": "/lab"}]}],
                "volumes": [{"name": "lab", "configMap": {"name": "load"}}]}}}}
    for ns in ("shop", "billing"):
        k("-n", ns, "create", "configmap", "load", "--from-file=" + os.path.join(os.path.dirname(__file__), "load.py"))
    apply([deploy(f"writer-{i}", "shop", ["produce", os.environ.get("RATE", "300"), t]) for i, t in enumerate(TOPICS)]
          + [deploy(f"reader-{i}", "billing", ["consume", t, f"group-{i}"]) for i, t in enumerate(TOPICS)])
    for ns in ("shop", "billing"):
        for name in k("-n", ns, "get", "deploy", "-o", "name").split():
            k("-n", ns, "rollout", "status", name, "--timeout=240s")


def neighbour():
    """One instrumented process beside the brokers, as a shipper or a mirror on a real node."""
    serve = ("import threading,time,urllib.request,http.server as h\n"
             "s=h.ThreadingHTTPServer(('',8080),h.SimpleHTTPRequestHandler)\n"
             "threading.Thread(target=s.serve_forever,daemon=True).start()\n"
             "while True:\n urllib.request.urlopen('http://127.0.0.1:8080/').read(); time.sleep(1)\n")
    k("create", "namespace", "other")
    apply([{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "neighbour", "namespace": "other"},
            "spec": {"selector": {"matchLabels": {"app": "neighbour"}}, "template": {
                "metadata": {"labels": {"app": "neighbour"}}, "spec": {
                    "nodeSelector": {"role": "kafka"}, "containers": [{
                        "name": "app", "image": "lab.local/load:1", "imagePullPolicy": "Never",
                        "command": ["python", "-c", serve]}]}}}}])
    k("-n", "other", "rollout", "status", "deploy/neighbour", "--timeout=240s")


def agent(java, exclude):
    base = os.path.join(os.path.dirname(__file__), "..", "graph", "obi.yaml")
    s = open(base).read()
    s = s.replace("__IMAGE__", IMAGE).replace("__RATIO__", "0").replace(
        "__FEATURES__", "application_red,application_service_graph,application_span_otel,network")
    s = s.replace("    __NETWORK__\n", "")
    s = s.replace("      port: 9465\n", "      port: 9465\n      ttl: 1h\n")
    s = re.sub(r"\n    otel_traces_export:.*?instrumentations: \[http, kafka\]", "", s, flags=re.S)
    names = "- k8s_namespace: '{kube-system,obi,local-path-storage,shop,billing}'"
    if exclude:
        names += "\n        - k8s_namespace: kafka\n          k8s_statefulset_name: kafka"
    s = s.replace("- k8s_namespace: '{kube-system,obi,legacy}'", names)
    s = s.replace("    javaagent:\n      enabled: true\n", f"    javaagent:\n      enabled: {str(java).lower()}\n")
    assert f"enabled: {str(java).lower()}" in s and "ttl: 1h" in s
    k("apply", "-f", "-", stdin=s)
    k("-n", "obi", "rollout", "restart", "ds/obi")
    k("-n", "obi", "rollout", "status", "ds/obi", "--timeout=300s")


def remove_agent():
    k("-n", "obi", "delete", "ds/obi", "--ignore-not-found", "--wait=true")
    k("-n", "obi", "wait", "--for=delete", "pod", "-l", "app=obi", "--timeout=120s", check=False)


def jmx():
    objects = " ".join(f"--object-name kafka.network:type=RequestMetrics,name={p},request={r}"
                       for p in PHASES for r in REQUESTS)
    out = {}
    for b in BROKERS:
        text = broker(b, "/opt/kafka/bin/kafka-run-class.sh org.apache.kafka.tools.JmxTool "
                         "--jmx-url service:jmx:rmi:///jndi/rmi://127.0.0.1:9999/jmxrmi --one-time true "
                         f"--report-format properties {objects}")
        for name, request, attr, value in re.findall(
                r"name=(\w+),request=(\w+):(\w+)=([\d.E-]+)", text):
            out[(b, name, request, attr)] = float(value)
    return out


def cpu():
    out = {}
    for b in BROKERS:
        stat = dict(line.split() for line in k("-n", "kafka", "exec", b, "--", "cat", "/sys/fs/cgroup/cpu.stat").splitlines())
        out[b] = (int(stat["user_usec"]), int(stat["system_usec"]))
    return out


def node():
    v = [int(x) for x in open("/proc/stat").readline().split()[1:9]]
    return dict(zip(["user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"], v))


def bpf():
    tool = sh("sh", "-c", "command -v bpftool || find /usr/lib/linux-tools* -name bpftool | head -1").strip()
    out = {}
    for p in json.loads(sh("sudo", tool, "-j", "prog", "show")):
        out[p["id"]] = (p.get("name", "") + " " + p.get("type", ""), p.get("run_time_ns", 0), p.get("run_cnt", 0))
    return out


def young_pauses(since, until):
    count, total = 0, 0.0
    for b in BROKERS:
        for line in k("-n", "kafka", "exec", b, "--", "cat", "/data/gc.log").splitlines():
            m = re.match(r"\[(\S+?)\+0000\].*Pause Young.* ([\d.]+)ms$", line)
            if m and since <= m.group(1) <= until:
                count += 1
                total += float(m.group(2))
    return count, total


def agent_series():
    """Series the agent on the brokers' node reports for the brokers."""
    nodes = k("get", "nodes", "-l", "role=kafka", "-o",
              "jsonpath={.items[*].status.addresses[?(@.type=='InternalIP')].address}").split()
    total = collections.Counter()
    for n in nodes:
        try:
            text = urllib.request.urlopen(f"http://{n}:9465/metrics", timeout=20).read().decode()
        except OSError:
            return None
        for line in text.splitlines():
            m = re.match(r"messaging_(process|client_operation)_duration_seconds_count\{(.*)\} (\S+)$", line)
            if m and 'k8s_owner_name="kafka"' in m.group(2):
                total[m.group(1)] += float(m.group(3))
    return dict(total)


def measure(step, run_agent):
    time.sleep(WARMUP)
    stamp = lambda: time.strftime("%Y-%m-%dT%H:%M:%S.000", time.gmtime())
    t0, m0, c0, n0, b0, s0 = stamp(), jmx(), cpu(), node(), bpf(), agent_series() if run_agent else None
    started = time.monotonic()
    time.sleep(WINDOW)
    seconds = time.monotonic() - started
    b1, n1, c1, m1, t1, s1 = bpf(), node(), cpu(), jmx(), stamp(), agent_series() if run_agent else None

    r = {"step": step, "seconds": round(seconds)}
    for req in REQUESTS:
        r[req + " req/s"] = round(sum(m1[(b, "TotalTimeMs", req, "Count")] - m0[(b, "TotalTimeMs", req, "Count")]
                                      for b in BROKERS) / seconds)
    for phase in PHASES:
        for req in REQUESTS:
            for attr in ("99thPercentile", "Mean"):
                r[f"{req} {phase} {attr}"] = round(sum(m1[(b, phase, req, attr)] for b in BROKERS) / 3, 2)
    r["broker user cores"] = round(sum(c1[b][0] - c0[b][0] for b in BROKERS) / 1e6 / seconds, 3)
    r["broker system cores"] = round(sum(c1[b][1] - c0[b][1] for b in BROKERS) / 1e6 / seconds, 3)
    d = {key: n1[key] - n0[key] for key in n0}
    for key in ("user", "system", "softirq", "idle"):
        r[f"runner {key} %"] = round(100 * d[key] / sum(d.values()), 2)
    count, total = young_pauses(t0, t1)
    r["young GC per min per broker"] = round(count / 3 / seconds * 60, 1)
    r["young pause mean ms"] = round(total / count, 2) if count else None
    r["GC ms per s per broker"] = round(total / 3 / seconds, 2)
    programs = collections.Counter()
    runs = collections.Counter()
    for pid, (name, ns, cnt) in b1.items():
        old = b0.get(pid, (name, 0, 0))
        programs[name] += ns - old[1]
        runs[name] += cnt - old[2]
    r["bpf cores"] = round(sum(programs.values()) / 1e9 / seconds, 4)
    r["bpf top"] = [(n, round(ns / 1e9 / seconds, 4), round(runs[n] / seconds)) for n, ns in programs.most_common(8) if ns]
    r["agent series of brokers"] = None if s1 is None else {kind: round(s1[kind] - (s0 or {}).get(kind, 0)) for kind in s1}
    print("RESULT " + json.dumps(r), flush=True)
    return r


def main():
    cluster()
    clients()
    if os.environ.get("NEIGHBOUR"):
        neighbour()
    sh("sudo", "sysctl", "-w", "kernel.bpf_stats_enabled=1")
    results = []
    for i, step in enumerate(STEPS):
        if step != "C":
            remove_agent()
            if i:
                restart_brokers()
        if step == "A":
            results.append(measure(step, False))
            continue
        if step == "C":
            remove_agent()
        else:
            agent(java=step != "B", exclude=step == "E")
        results.append(measure(step, step != "C"))
        if step != "C":
            logs = k("-n", "obi", "logs", "ds/obi", "--all-pods=true", "--prefix")
            seen = [line[:300] for line in logs.splitlines() if "cmd=/opt/java" in line or "attach" in line.lower()]
            print(f"agent log of step {step}:", *seen[:12], sep="\n  ")
    keys = [key for key in results[0] if key not in ("step", "bpf top")]
    print("\n| metric | " + " | ".join(r["step"] for r in results) + " |")
    print("|---" * (len(results) + 1) + "|")
    for key in keys:
        print(f"| {key} | " + " | ".join(str(r[key]) for r in results) + " |")


main()
