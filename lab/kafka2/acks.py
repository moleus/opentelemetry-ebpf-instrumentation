"""Lab: Produce requests with acks=0 against the produce spans OBI reports, by message size."""
import json
import re
import subprocess
import sys
import time

BOOT = "kafka-0.kafka.kafka.svc.cluster.local:9092"
CASES = [
    # name, client, acks, line sizes of the payload file
    ("java-1000", "java", "0", [1000]),
    ("java-7900", "java", "0", [7900]),
    ("java-8192", "java", "0", [8192]),
    ("java-65536", "java", "0", [65536]),
    ("java-mixed-1-large-in-200", "java", "0", [1000] * 199 + [65536]),
    ("java-65536-acks1", "java", "1", [65536]),
    ("kcat-1000", "kcat", "0", [1000]),
    ("kcat-65536", "kcat", "0", [65536]),
]


def sh(*cmd, data=None, check=True):
    r = subprocess.run(cmd, input=data, capture_output=True, text=True)
    if check and r.returncode != 0:
        sys.exit(f"{' '.join(cmd)}\n{r.stdout}\n{r.stderr}")
    return r.stdout.strip()


def broker(*args):
    return sh("kubectl", "-n", "kafka", "exec", "kafka-0", "--", *args)


def deployment(name, client, acks, sizes):
    payload = " ".join(f"head -c {n} /dev/zero | tr '\\0' a; echo;" for n in sizes) if len(sizes) == 1 else (
        f"for i in $(seq 1 {len(sizes) - 1}); do head -c {sizes[0]} /dev/zero | tr '\\0' a; echo; done; "
        f"head -c {sizes[-1]} /dev/zero | tr '\\0' a; echo;")
    if client == "java":
        image = "apache/kafka:3.9.1"
        run = (f"exec /opt/kafka/bin/kafka-producer-perf-test.sh --topic {name} --num-records 100000000 "
               f"--throughput 10 --payload-file /tmp/p --producer-props bootstrap.servers={BOOT} acks={acks} "
               f"batch.size=0 linger.ms=0 metadata.max.age.ms=10000")
    else:
        image = "edenhill/kcat:1.7.1"
        run = (f"while true; do cat /tmp/p; sleep 0.1; done | "
               f"kcat -P -b {BOOT} -t {name} -X acks={acks} -X topic.metadata.refresh.interval.ms=10000")
    script = f"( {payload} ) > /tmp/p; {run}"
    return {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": name, "namespace": "shop"},
            "spec": {"replicas": 1, "selector": {"matchLabels": {"app": name}}, "template": {
                "metadata": {"labels": {"app": name}},
                "spec": {"nodeSelector": {"role": "apps"}, "terminationGracePeriodSeconds": 1,
                         "containers": [{"name": "app", "image": image, "command": ["sh", "-c", script],
                                         "env": [{"name": "KAFKA_HEAP_OPTS", "value": "-Xms64m -Xmx128m"}]}]}}}}


def offsets():
    out = {}
    for line in broker("/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092").splitlines():
        topic, _, offset = line.split(":")
        out[topic] = out.get(topic, 0) + int(offset)
    return out


def scrape():
    nodes = json.loads(sh("kubectl", "get", "nodes", "-o", "json"))["items"]
    out = {}
    for n in nodes:
        ip = [a["address"] for a in n["status"]["addresses"] if a["type"] == "InternalIP"][0]
        for line in sh("curl", "-s", "-m", "10", f"http://{ip}:9465/metrics").splitlines():
            m = re.match(r"(messaging_\w+_count)\{(.*)\} ([0-9.e+]+)$", line)
            if m:
                lb = dict(re.findall(r'(\w+)="([^"]*)"', m.group(2)))
                key = (lb.get("messaging_destination_name"), m.group(1), lb.get("k8s_owner_name"),
                       lb.get("messaging_operation_name"))
                out[key] = out.get(key, 0) + float(m.group(3))
    return out


for name, *_ in CASES:
    broker("/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create", "--topic", name,
           "--config", "max.message.bytes=2000000")
for case in CASES:
    sh("kubectl", "apply", "-f", "-", data=json.dumps(deployment(*case)))
for name, *_ in CASES:
    sh("kubectl", "-n", "shop", "rollout", "status", f"deploy/{name}", "--timeout=300s")
time.sleep(60)
s0, o0 = scrape(), offsets()
time.sleep(120)
o1, s1 = offsets(), scrape()
print("| case | records written by the broker | OBI series (metric, workload, operation) = count delta |")
print("|---|---|---|")
for name, *_ in CASES:
    rows = [f"{m.replace('messaging_', '').replace('_duration_seconds_count', '')}/{w}/{op} = {s1[k] - s0.get(k, 0):.0f}"
            for k in sorted(s1, key=str) if k[0] == name for _, m, w, op in [k]]
    print(f"| {name} | {o1.get(name, 0) - o0.get(name, 0)} | {'; '.join(rows) or 'no series'} |")
print("## totals since start (metric series per topic)")
for k in sorted(s1, key=str):
    print(f"  {k} {s1[k]:.0f} (offset {offsets().get(k[0])})")
