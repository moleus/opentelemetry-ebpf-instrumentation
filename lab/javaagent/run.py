#!/usr/bin/env python3
"""Lab: what the OBI Java agent costs a JVM that serves TLS.

One fresh JVM per variant, the same load in every variant:
  A  no OBI
  B  OBI with the unchanged agent
  C  OBI with the patched agent
  D  unchanged agent after OBI has left
  E  patched agent after OBI has left

APP=executors is another question: what the agent costs a short-lived Kafka client JVM that runs
under a container memory limit of heap plus the default overhead of a Spark executor.
"""
import base64
import csv
import datetime
import json
import os
import re
import secrets
import ssl
import subprocess
import sys
import time
import urllib.request

APP = os.environ["APP"]
VARIANTS = os.environ["VARIANTS"].split(",")
IMAGES = {v: os.environ.get("IMAGE_BASE", "") for v in "BD"}
IMAGES.update({v: os.environ.get("IMAGE_PATCH", "") for v in "CEFR"})
T_OBI = int(os.environ.get("T_OBI", "30"))
T_SETTLE = int(os.environ.get("T_SETTLE", "75"))
T_GAP = int(os.environ.get("T_GAP", "45"))
SEQ = 0
T_RESTART = int(os.environ.get("T_RESTART", "40"))
WINDOW = int(os.environ.get("WINDOW", "180"))
HEAP = os.environ.get("HEAP", "2g" if APP == "opensearch" else "1g")
PRODUCERS = int(os.environ.get("PRODUCERS", "3"))
RATE = int(os.environ.get("RATE", "5000"))
RECORD = int(os.environ.get("RECORD", "1000"))
SEARCHERS = int(os.environ.get("SEARCHERS", "8"))
SEARCH_RPS = float(os.environ.get("SEARCH_RPS", "6"))
BULK_RPS = float(os.environ.get("BULK_RPS", "2"))
CHURN_RPS = float(os.environ.get("CHURN_RPS", "10"))
KAFKA_IMAGE = os.environ.get("KAFKA_IMAGE", "apache/kafka:4.3.0")
OS_IMAGE = os.environ.get("OS_IMAGE", "public.ecr.aws/opensearchproject/opensearch:3.9.0")
HERE = os.path.dirname(os.path.abspath(__file__))
LAB = "/tmp/lab"
OUT = f"{LAB}/out"
PORT = 9200 if APP == "opensearch" else 9093
EXEC_HEAP_MB = int(os.environ.get("EXEC_HEAP_MB", "1024"))
EXEC_LIMIT_MB = EXEC_HEAP_MB + int(os.environ.get("EXEC_OVERHEAD_MB", "384"))
EXEC_SECONDS = int(os.environ.get("EXEC_SECONDS", "90"))
EXEC_CYCLES = int(os.environ.get("EXEC_CYCLES", "5"))
OS_PASSWORD = "Aa1!" + secrets.token_urlsafe(12)
CTX = ssl._create_unverified_context()
TICK = os.sysconf("SC_CLK_TCK")


def sh(*cmd, check=True, data=None):
    r = subprocess.run(cmd, input=data, capture_output=True, text=True)
    if check and r.returncode != 0:
        sys.exit(f"FAILED: {' '.join(cmd)}\n{r.stdout[-3000:]}\n{r.stderr[-3000:]}")
    return r.stdout.strip()


def wait_until(t):
    while time.time() < t:
        time.sleep(min(1.0, max(0.0, t - time.time())))


def retry(what, fn, seconds):
    end = time.time() + seconds
    while True:
        try:
            v = fn()
            if v:
                return v
        except Exception as e:  # noqa: BLE001
            err = e
        else:
            err = "not ready"
        if time.time() > end:
            sys.exit(f"timeout waiting for {what}: {err}")
        time.sleep(2)


def cleanup():
    for c in ("obi", "exec", "client", "server"):
        sh("docker", "rm", "-f", "-v", c, check=False)


def java_pid(marker):
    for line in sh("docker", "top", "server", "-eo", "pid,args").splitlines()[1:]:
        pid, _, args = line.strip().partition(" ")
        if marker in args and "java" in args.split()[0]:
            return int(pid)
    sys.exit(f"no java process with {marker}")


def proc_sample(pid):
    rss = 0
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1]) / 1024
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(") ", 1)[1].split()
    return rss, int(fields[11]) / TICK, int(fields[12]) / TICK


def obi_start(image, selector=f"open_ports: {PORT}", attach_timeout="10s"):
    os.makedirs(f"{LAB}/obi", exist_ok=True)
    with open(f"{LAB}/obi/obi-config.yml", "w") as f:
        f.write(f"""log_level: info
javaagent:
  enabled: true
  attach_timeout: {attach_timeout}
discovery:
  instrument:
    - {selector}
routes:
  unmatched: heuristic
metrics:
  features: [application_red]
prometheus_export:
  port: 9465
  path: /metrics
  ttl: 1h
  instrumentations: [http, kafka]
ebpf:
  context_propagation: disabled
  track_request_headers: true
  buffer_sizes: {{http: 8192, kafka: 8192}}
""")
    with open(f"{LAB}/obi/rules.yaml", "w") as f:
        f.write("default: {ratio: 0, errors: false}\nlimits: {spans_per_second: 200, burst: 400}\n")
    sh("docker", "run", "-d", "--name", "obi", "--privileged", "--pid=host", "--network=host",
       "-v", f"{LAB}/obi:/config:ro", "-v", f"{LAB}/obi:/etc/obi-agent:ro",
       "-v", "/sys/kernel/tracing:/sys/kernel/tracing:ro",
       "-e", "GOGC=50", "-e", "GOMEMLIMIT=358MiB",
       "-e", "OTEL_EBPF_EXCLUDE_OTEL_INSTRUMENTED_SERVICES=false",
       image, "--config=/config/obi-config.yml")


def obi_log(name):
    r = subprocess.run(["docker", "logs", "obi"], capture_output=True, text=True)
    text = r.stdout + r.stderr
    with open(f"{OUT}/{name}-obi.log", "w") as f:
        f.write(text)
    return text


def obi_scrape():
    out = {}
    try:
        body = urllib.request.urlopen("http://127.0.0.1:9465/metrics", timeout=10).read().decode()
    except Exception as e:  # noqa: BLE001
        print(f"  scrape failed: {e}")
        return out
    for line in body.splitlines():
        m = re.match(r"((?:messaging|http_server|http_client)_\w+_count)\{(.*)\} ([0-9.e+]+)$", line)
        if not m:
            continue
        lb = dict(re.findall(r'(\w+)="([^"]*)"', m.group(2)))
        key = "|".join([m.group(1).replace("_duration_seconds_count", ""),
                        lb.get("messaging_operation_name", lb.get("http_request_method", "")),
                        lb.get("messaging_destination_name", lb.get("http_response_status_code", ""))])
        out[key] = out.get(key, 0) + float(m.group(3))
    return out


def gc_log(path, t0, t1):
    pauses, heap_after, eden, region_mb, cycles = [], [], [], 1, 0
    kinds = {}
    with open(path, errors="replace") as f:
        for line in f:
            m = re.search(r"Heap Region Size: (\d+)M", line)
            if m:
                region_mb = int(m.group(1))
                continue
            ts = re.match(r"\[(\d{4}-[^\]]+)\]", line)
            if not ts:
                continue
            try:
                t = datetime.datetime.strptime(ts.group(1), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp()
            except ValueError:
                continue
            if not t0 <= t <= t1:
                continue
            m = re.search(r"GC\(\d+\) Pause (\w+).*? (\d+)M->(\d+)M\((\d+)M\) ([\d.]+)ms", line)
            if m:
                kinds[m.group(1)] = kinds.get(m.group(1), 0) + 1
                pauses.append(float(m.group(5)))
                heap_after.append(int(m.group(3)))
                continue
            m = re.search(r"GC\(\d+\) Eden regions: (\d+)->", line)
            if m:
                eden.append(int(m.group(1)) * region_mb)
                continue
            if re.search(r"GC\(\d+\) Concurrent Mark Cycle [\d.]+ms", line):
                cycles += 1
    sec = t1 - t0
    pauses.sort()
    return {
        "gc_young_per_min": round(kinds.get("Young", 0) * 60 / sec, 2),
        "gc_other_pauses": sum(v for k, v in kinds.items() if k != "Young"),
        "gc_full": kinds.get("Full", 0),
        "gc_concurrent_cycles": cycles,
        "gc_pause_ms_per_s": round(sum(pauses) / sec, 3),
        "gc_pause_mean_ms": round(sum(pauses) / len(pauses), 2) if pauses else 0,
        "gc_pause_p99_ms": round(pauses[int(len(pauses) * 0.99) - 1], 2) if pauses else 0,
        "gc_pause_max_ms": round(pauses[-1], 2) if pauses else 0,
        "heap_after_gc_mb_mean": round(sum(heap_after) / len(heap_after), 1) if heap_after else 0,
        "heap_after_gc_mb_max": max(heap_after) if heap_after else 0,
        "eden_mb_mean": round(sum(eden) / len(eden), 1) if eden else 0,
    }


def heartbeat_age():
    beat = subprocess.run(["docker", "exec", "server", "stat", "-c", "%Y", "/tmp/obi-java-agent.alive"],
                          capture_output=True, text=True).stdout.strip()
    return round(time.time() - int(beat)) if beat.isdigit() else None


def window(name, variant, pid, sampler):
    """Run the common timeline; sampler() returns a dict of JVM numbers read from the application."""
    t_load = time.time()
    wait_until(t_load + T_OBI)
    if variant != "A":
        obi_start(IMAGES[variant])
        print(f"  OBI started: {IMAGES[variant]}")
    wait_until(t_load + T_OBI + T_SETTLE)
    log = obi_log(name) if variant != "A" else ""
    app_log = subprocess.run(["docker", "logs", "server"], capture_output=True, text=True)
    app_log = app_log.stdout + app_log.stderr
    loaded = "A Java agent has been loaded dynamically" in app_log
    for line in app_log.splitlines():
        if re.search(r"java agent|obi|bytebuddy|Failed to", line, re.I):
            print("  jvm: " + line[:300])
    for line in log.splitlines():
        if re.search(r"java|jvm", line, re.I):
            print("  obi: " + line[:300])
    if variant != "A" and not loaded:
        print("  WARNING: the JVM did not report a loaded agent")
    if variant in "DEF":
        sh("docker", "rm", "-f", "obi")
        print("  OBI removed")
    wait_until(t_load + T_OBI + T_SETTLE + T_GAP)
    restart = {}
    if variant == "F":
        restart["heartbeat_age_before_restart_s"] = heartbeat_age()
        obi_start(IMAGES[variant])
        print(f"  OBI started again, heartbeat age before: {restart['heartbeat_age_before_restart_s']} s")
        time.sleep(T_RESTART)
    t0 = time.time()
    c0 = obi_scrape() if variant in "BCF" else {}
    rss0, u0, s0 = proc_sample(pid)
    samples = []
    while time.time() < t0 + WINDOW:
        tick = time.time()
        row = {"t": tick, "rss": proc_sample(pid)[0]}
        try:
            row.update(sampler())
        except Exception as e:  # noqa: BLE001
            print(f"  sample failed: {e}")
        samples.append(row)
        wait_until(tick + 2)
    t1 = time.time()
    _, u1, s1 = proc_sample(pid)
    age = heartbeat_age()
    print(f"  heartbeat file age at the end of the window: {age} s")
    c1 = obi_scrape() if variant in "BCF" else {}
    if variant in "BCF":
        obi_log(name)
        print(f"  obi series: {len(c1)}; " + "; ".join(f"{k}={v:.0f}" for k, v in sorted(c1.items())[:12]))
    with open(f"{OUT}/{name}-server.log", "w") as f:
        r = subprocess.run(["docker", "logs", "--tail", "400", "server"], capture_output=True, text=True)
        f.write(r.stdout + r.stderr)
    with open(f"{OUT}/{name}-diag.log", "w") as f:
        r = subprocess.run(["docker", "logs", "--timestamps", "server"], capture_output=True, text=True)
        f.writelines(line + "\n" for line in (r.stdout + r.stderr).splitlines() if "OBIDIAG" in line)
    res = {
        "variant": variant, "app": APP, "heap": HEAP, "agent_loaded": loaded, "t0": t0, "t1": t1,
        "rss_mb_mean": round(sum(r["rss"] for r in samples) / len(samples), 1),
        "rss_mb_max": round(max(r["rss"] for r in samples), 1),
        "cpu_user_cores": round((u1 - u0) / (t1 - t0), 3),
        "cpu_sys_cores": round((s1 - s0) / (t1 - t0), 3),
        "heartbeat_age_s": age,
        "obi": {k: round(c1[k] - c0.get(k, 0)) for k in sorted(c1) if c1[k] - c0.get(k, 0) > 0},
    }
    res.update(restart)
    return res, samples


def series(samples, key):
    return [r[key] for r in samples if key in r]


def direct_stats(res, samples):
    d = series(samples, "direct")
    if d:
        res["direct_mb_mean"] = round(sum(d) / len(d) / 2**20, 1)
        res["direct_mb_max"] = round(max(d) / 2**20, 1)
        res["direct_buffers_max"] = max(series(samples, "direct_count"))
    c = series(samples, "classes")
    if c:
        res["classes"] = c[-1]


# ---------------------------------------------------------------- Kafka

def kafka_setup_files():
    os.makedirs(f"{LAB}/certs", exist_ok=True)
    os.makedirs(f"{LAB}/kafka", exist_ok=True)
    sh("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=server",
       "-addext", "subjectAltName=DNS:server", "-keyout", f"{LAB}/certs/key.pem", "-out", f"{LAB}/certs/ca.pem")
    with open(f"{LAB}/certs/keystore.pem", "w") as f:
        f.write(open(f"{LAB}/certs/key.pem").read() + open(f"{LAB}/certs/ca.pem").read())
    sh("chmod", "-R", "a+rX", f"{LAB}/certs")
    jaas = ('org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" '
            'password="lab-admin" user_admin="lab-admin" user_app="lab-app";')
    with open(f"{LAB}/kafka/server.properties", "w") as f:
        f.write(f"""node.id=1
process.roles=broker,controller
listeners=SASL_SSL://:9093,CONTROLLER://:9094
advertised.listeners=SASL_SSL://server:9093
listener.security.protocol.map=SASL_SSL:SASL_SSL,CONTROLLER:PLAINTEXT
inter.broker.listener.name=SASL_SSL
sasl.enabled.mechanisms=PLAIN
sasl.mechanism.inter.broker.protocol=PLAIN
listener.name.sasl_ssl.plain.sasl.jaas.config={jaas}
controller.listener.names=CONTROLLER
controller.quorum.voters=1@localhost:9094
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.dirs=/tmp/kraft-logs
log.retention.bytes=268435456
log.segment.bytes=67108864
log.retention.check.interval.ms=30000
ssl.keystore.type=PEM
ssl.keystore.location=/certs/keystore.pem
ssl.truststore.type=PEM
ssl.truststore.location=/certs/ca.pem
""")
    with open(f"{LAB}/kafka/client.properties", "w") as f:
        f.write("""security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="app" password="lab-app";
ssl.truststore.type=PEM
ssl.truststore.location=/certs/ca.pem
metadata.max.age.ms=10000
""")


JMX_URL = "service:jmx:rmi:///jndi/rmi://server:9999/jmxrmi"
JMX_DIRECT = "java.nio:type=BufferPool,name=direct"
JMX_PRODUCE = "kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Produce"
JMX_FETCH = "kafka.network:type=RequestMetrics,name=TotalTimeMs,request=FetchConsumer"


def jmx_tool(path, objects, attrs, *extra, url=JMX_URL):
    """JmxTool prints rows only when every object has every listed attribute, so one process per group."""
    cmd = ["docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx96m", "client", "/opt/kafka/bin/kafka-run-class.sh",
           "org.apache.kafka.tools.JmxTool", "--jmx-url", url, "--attributes", attrs, *extra]
    for o in objects:
        cmd += ["--object-name", o]
    return subprocess.Popen(cmd, stdout=open(path, "w"), stderr=subprocess.DEVNULL)


def jmx_rows(path, t0, t1):
    rows = list(csv.reader(open(path)))
    head = [i for i, r in enumerate(rows) if r and r[0].strip('"') == "time"]
    if not head:
        sys.exit(f"JmxTool printed no header in {path}:\n" + "\n".join(",".join(r) for r in rows[:20]))
    cols = [c.strip().strip('"') for c in rows[head[0]]]
    data = []
    for r in rows[head[0] + 1:]:
        try:
            vals = [float(x) for x in r]
        except ValueError:
            continue
        if len(vals) == len(cols) and t0 <= vals[0] / 1000 <= t1:
            data.append(dict(zip(cols, vals)))
    if not data:
        sys.exit(f"JmxTool printed no rows in the window in {path}")

    def col(bean, attr):
        parts = bean.replace(":", ",").split(",") + [attr]
        match = [c for c in cols if c.endswith(":" + attr) and all(p in c for p in parts)]
        if len(match) != 1:
            sys.exit(f"JMX column {bean}:{attr} not found in {cols}")
        return [d[match[0]] for d in data]

    return data, col


def client(*args, detach=False, env=None):
    cmd = ["docker", "exec"] + (["-d"] if detach else [])
    for k, v in (env or {}).items():
        cmd += ["-e", f"{k}={v}"]
    return sh(*cmd, "client", *args)


def jmx_opts(host, port):
    return (f"-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.port={port} "
            f"-Dcom.sun.management.jmxremote.rmi.port={port} -Dcom.sun.management.jmxremote.authenticate=false "
            f"-Dcom.sun.management.jmxremote.ssl=false -Djava.rmi.server.hostname={host}")


def kafka_start():
    cleanup()
    sh("docker", "run", "-d", "--name", "server", "--hostname", "server", "--network", "lab",
       "-v", f"{LAB}/kafka:/conf:ro", "-v", f"{LAB}/certs:/certs:ro",
       "-e", f"KAFKA_HEAP_OPTS=-Xms{HEAP} -Xmx{HEAP}", "-e", f"KAFKA_JMX_OPTS={jmx_opts('server', 9999)}",
       "--entrypoint", "sh", KAFKA_IMAGE, "-c",
       "/opt/kafka/bin/kafka-storage.sh format -t MkU3OEVBNTcwNTJENDM2Qk -c /conf/server.properties >/dev/null && "
       "exec /opt/kafka/bin/kafka-server-start.sh /conf/server.properties")
    sh("docker", "run", "-d", "--name", "client", "--network", "lab",
       "-v", f"{LAB}/kafka:/conf:ro", "-v", f"{LAB}/certs:/certs:ro",
       "--entrypoint", "sleep", KAFKA_IMAGE, "infinity")
    admin = ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "server:9093",
             "--command-config", "/conf/client.properties"]
    retry("broker", lambda: subprocess.run(["docker", "exec", "client", *admin, "--list"],
                                           capture_output=True).returncode == 0, 120)
    return admin


def produce(topic):
    client("sh", "-c",
           f"/opt/kafka/bin/kafka-producer-perf-test.sh --topic {topic} --num-records 2000000000 "
           f"--throughput {RATE} --record-size {RECORD} --producer.config /conf/client.properties "
           f"--producer-props bootstrap.servers=server:9093 acks=1 linger.ms=0 > /tmp/producer-{topic}.log 2>&1",
           detach=True, env={"KAFKA_HEAP_OPTS": "-Xmx256m"})


def kafka_variant(variant):
    name = f"kafka-{variant}" + (f"-{SEQ}" if VARIANTS.count(variant) > 1 else "")
    admin = kafka_start()
    for i in range(PRODUCERS):
        client(*admin, "--create", "--topic", f"orders-{i}", "--partitions", "3")
    pid = java_pid("kafka.Kafka")
    for i in range(PRODUCERS):
        client("sh", "-c",
               f"/opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-server server:9093 --topic orders-{i} "
               f"--messages 2000000000 --group readers-{i} --consumer.config /conf/client.properties "
               f"--timeout 3600000 > /tmp/consumer-{i}.log 2>&1",
               detach=True, env={"KAFKA_HEAP_OPTS": "-Xmx256m"})
        produce(f"orders-{i}")
    tools = [jmx_tool(f"{OUT}/{name}-jmx-direct.csv", [JMX_DIRECT], "MemoryUsed,Count", "--reporting-interval", "2000"),
             jmx_tool(f"{OUT}/{name}-jmx-requests.csv", [JMX_PRODUCE, JMX_FETCH],
                      "Count,Mean,50thPercentile,99thPercentile", "--reporting-interval", "2000")]
    res, samples = window(name, variant, pid, dict)
    for t in tools:
        t.terminate()
    jmx_tool(f"{OUT}/{name}-jmx-classes.csv", ["java.lang:type=ClassLoading"], "LoadedClassCount",
             "--one-time", "true").wait(timeout=60)
    data, col = jmx_rows(f"{OUT}/{name}-jmx-direct.csv", res["t0"], res["t1"])
    direct = col(JMX_DIRECT, "MemoryUsed")
    res["direct_mb_mean"] = round(sum(direct) / len(direct) / 2**20, 1)
    res["direct_mb_max"] = round(max(direct) / 2**20, 1)
    res["direct_buffers_max"] = int(max(col(JMX_DIRECT, "Count")))
    _, classes = jmx_rows(f"{OUT}/{name}-jmx-classes.csv", 0, 1e12)
    res["classes"] = int(classes("java.lang:type=ClassLoading", "LoadedClassCount")[-1])
    data, col = jmx_rows(f"{OUT}/{name}-jmx-requests.csv", res["t0"], res["t1"])
    produced = col(JMX_PRODUCE, "Count")
    fetch = col(JMX_FETCH, "Count")
    span = (data[-1]["time"] - data[0]["time"]) / 1000
    res["p99_ms"] = round(col(JMX_PRODUCE, "99thPercentile")[-1], 2)
    res["p50_ms"] = round(col(JMX_PRODUCE, "50thPercentile")[-1], 2)
    res["mean_ms"] = round(col(JMX_PRODUCE, "Mean")[-1], 3)
    res["requests_per_s"] = round((produced[-1] - produced[0]) / span, 1)
    res["fetch_per_s"] = round((fetch[-1] - fetch[0]) / span, 1)
    res["truth"] = {"produce": round((produced[-1] - produced[0]) * (res["t1"] - res["t0"]) / span),
                    "fetch": round((fetch[-1] - fetch[0]) * (res["t1"] - res["t0"]) / span)}
    sh("docker", "cp", "server:/opt/kafka/logs/kafkaServer-gc.log", f"{OUT}/{name}-gc.log")
    res.update(gc_log(f"{OUT}/{name}-gc.log", res["t0"], res["t1"]))
    lat = []
    for i in range(PRODUCERS):
        for line in client("cat", f"/tmp/producer-orders-{i}.log").splitlines()[-int(WINDOW / 5):]:
            m = re.search(r"([\d.]+) ms avg latency", line)
            if m:
                lat.append(float(m.group(1)))
    res["client_avg_ms"] = round(sum(lat) / len(lat), 2) if lat else None
    return res


# ---------------------------------------------------------------- short-lived Kafka clients

def stamp(text):
    return datetime.datetime.fromisoformat(re.sub(r"(\.\d{6})\d*", r"\1", text).replace("Z", "+00:00")).timestamp()


def cgroup_mb(cid, name):
    try:
        with open(f"/sys/fs/cgroup/system.slice/docker-{cid}.scope/{name}") as f:
            return int(f.read()) / 2**20
    except (OSError, ValueError):
        return 0


def fetch_requests():
    path = f"{OUT}/fetch-count.csv"
    jmx_tool(path, [JMX_FETCH], "Count", "--one-time", "true").wait(timeout=60)
    _, col = jmx_rows(path, 0, 1e12)
    return int(col(JMX_FETCH, "Count")[-1])


def obi_scrape_settled():
    last = obi_scrape()
    for _ in range(10):
        time.sleep(3)
        now = obi_scrape()
        if now == last:
            break
        last = now
    return last


def executor(name, variant, cycle, read_only=()):
    """One JVM: starts, reads Kafka over TLS as fast as it can, is stopped after EXEC_SECONDS."""
    sh("docker", "rm", "-f", "exec", check=False)
    fetch0 = fetch_requests()
    seen0 = obi_scrape_settled() if variant != "A" else {}
    since = time.time()
    cid = sh("docker", "run", "-d", "--name", "exec", "--hostname", "exec", "--network", "lab",
             "--memory", f"{EXEC_LIMIT_MB}m", "--memory-swap", f"{EXEC_LIMIT_MB}m", *read_only,
             "-v", f"{LAB}/kafka:/conf:ro", "-v", f"{LAB}/certs:/certs:ro",
             "-e", f"KAFKA_HEAP_OPTS=-Xms{EXEC_HEAP_MB}m -Xmx{EXEC_HEAP_MB}m -XX:+AlwaysPreTouch",
             "-e", f"KAFKA_JMX_OPTS={jmx_opts('exec', 9998)}",
             "--entrypoint", "sh", KAFKA_IMAGE, "-c",
             f"exec timeout {EXEC_SECONDS} /opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-server server:9093 "
             "--topic orders-0 --messages 2000000000 --group executors --consumer.config /conf/client.properties "
             "--timeout 3600000 --show-detailed-stats --reporting-interval 5000")
    csv_path = f"{OUT}/{name}-{cycle}-direct.csv"
    tool = jmx_tool(csv_path, [JMX_DIRECT], "MemoryUsed,Count", "--reporting-interval", "1000",
                    url="service:jmx:rmi:///jndi/rmi://exec:9998/jmxrmi")
    pid, rss_peak, cg_peak, cg_now = None, 0, 0, []
    while sh("docker", "inspect", "-f", "{{.State.Running}}", "exec", check=False) == "true":
        if pid is None:
            for line in sh("docker", "top", "exec", "-eo", "pid,args", check=False).splitlines()[1:]:
                if "ConsumerPerformance" in line and "java" in line.split()[1]:
                    pid = int(line.split()[0])
        try:
            with open(f"/proc/{pid}/status") as f:
                for line in f:
                    if line.startswith("VmHWM:"):
                        rss_peak = max(rss_peak, int(line.split()[1]) / 1024)
        except (OSError, TypeError):
            pass
        cg_peak = max(cg_peak, cgroup_mb(cid, "memory.peak"))
        cg_now.append(cgroup_mb(cid, "memory.current"))
        time.sleep(1)
    tool.terminate()
    oom, code, started = sh("docker", "inspect", "-f", "{{.State.OOMKilled}} {{.State.ExitCode}} {{.State.StartedAt}}",
                            "exec").split()
    logs = subprocess.run(["docker", "logs", "--timestamps", "exec"], capture_output=True, text=True)
    logs = logs.stdout + logs.stderr
    with open(f"{OUT}/{name}-{cycle}-exec.log", "w") as f:
        f.write(logs)
    res = {"cycle": cycle, "lifetime_s": round(time.time() - since), "exit": int(code), "oom_killed": oom == "true",
           "rss_peak_mb": round(rss_peak), "cgroup_peak_mb": round(max([cg_peak] + cg_now)),
           "agent_loaded": "A Java agent has been loaded dynamically" in logs}
    for line in logs.splitlines():
        if "A Java agent has been loaded dynamically" in line:
            res["agent_load_started_s"] = round(stamp(line.split()[0]) - stamp(started), 1)
    stats = [float(m.group(1)) for m in re.finditer(r"^\S+ \d{4}-[^,]+, \d+, ([\d.]+), ", logs, re.M)]
    res["consumed_mb"] = round(max(stats)) if stats else 0
    try:
        data, col = jmx_rows(csv_path, 0, 1e12)
        res["direct_mb_max"] = round(max(col(JMX_DIRECT, "MemoryUsed")) / 2**20, 1)
        res["direct_buffers_max"] = int(max(col(JMX_DIRECT, "Count")))
    except SystemExit as e:
        print(f"  no direct memory samples: {str(e)[:120]}")
    res["fetch_requests"] = fetch_requests() - fetch0
    if variant != "A":
        seen = obi_scrape_settled()
        res["obi"] = {k: round(seen[k] - seen0.get(k, 0)) for k in sorted(seen) if seen[k] - seen0.get(k, 0) > 0}
        for line in obi_log(name).splitlines():
            m = re.match(r"time=(\S+) ", line)
            if not m or stamp(m.group(1)) < since:
                continue
            if "Java Agent loaded" in line:
                res["attach"] = " ".join(re.findall(r"(?:load|total)=\S+", line))
            elif "java attach timed out" in line or "couldn't attach" in line or "temp directory" in line:
                res["attach"] = "failed: " + re.sub(r".*msg=", "", line)[:80]
    print("  JVM " + json.dumps(res), flush=True)
    return res


def executors_variant(variant):
    name = f"executors-{variant}"
    admin = kafka_start()
    client(*admin, "--create", "--topic", "orders-0", "--partitions", "3")
    produce("orders-0")
    if variant != "A":
        obi_start(IMAGES[variant], "cmd_args: '*--group executors*'", "60s")
    time.sleep(20)
    read_only = ("--read-only", "--tmpfs", "/work", "-e", "LOG_DIR=/work") if variant == "R" else ()
    jvms = [executor(name, variant, i, read_only) for i in range(2 if variant == "R" else EXEC_CYCLES)]
    res = {"variant": variant, "app": APP, "heap_mb": EXEC_HEAP_MB, "limit_mb": EXEC_LIMIT_MB, "jvms": jvms,
           "oom_kills": sum(j["oom_killed"] for j in jvms)}
    for key in ("rss_peak_mb", "cgroup_peak_mb", "direct_mb_max", "direct_buffers_max", "consumed_mb",
                "agent_load_started_s"):
        vals = [j[key] for j in jvms if key in j]
        if vals:
            res[key] = f"{sum(vals) / len(vals):.0f} ({min(vals):.0f}–{max(vals):.0f})"
    res["attach"] = "; ".join(j.get("attach", "—") for j in jvms)
    res["agent_loaded"] = sum(j["agent_loaded"] for j in jvms)
    return res


# ---------------------------------------------------------------- OpenSearch

def os_call(method, path, body=None, timeout=30):
    req = urllib.request.Request(f"https://127.0.0.1:9200{path}", data=body, method=method)
    req.add_header("Authorization", "Basic " + base64.b64encode(f"admin:{OS_PASSWORD}".encode()).decode())
    if body is not None:
        req.add_header("Content-Type", "application/x-ndjson" if path.endswith("_bulk") else "application/json")
    with urllib.request.urlopen(req, context=CTX, timeout=timeout) as r:
        return json.loads(r.read())


def os_sample():
    j = next(iter(os_call("GET", "/_nodes/_local/stats/jvm", timeout=5)["nodes"].values()))["jvm"]
    return {"direct": j["buffer_pools"]["direct"]["used_in_bytes"],
            "direct_count": j["buffer_pools"]["direct"]["count"],
            "classes": j["classes"]["current_loaded_count"]}


def opensearch_variant(variant):
    name = f"opensearch-{variant}"
    cleanup()
    sh("docker", "run", "-d", "--name", "server", "--hostname", "server", "--network", "lab", "-p", "9200:9200",
       "-e", "discovery.type=single-node", "-e", f"OPENSEARCH_INITIAL_ADMIN_PASSWORD={OS_PASSWORD}",
       "-e", f"OPENSEARCH_JAVA_OPTS=-Xms{HEAP} -Xmx{HEAP}", OS_IMAGE)
    retry("opensearch", lambda: os_call("GET", "/_cluster/health")["status"] in ("green", "yellow"), 240)
    index = json.dumps({"settings": {"number_of_shards": 1, "number_of_replicas": 0}}).encode()
    os_call("PUT", "/docs", index)
    os_call("PUT", "/ingest", index)
    words = [secrets.token_hex(4) for _ in range(2000)]
    for b in range(40):
        lines = []
        for i in range(500):
            lines.append('{"index":{}}')
            lines.append(json.dumps({"n": b * 500 + i, "text": " ".join(secrets.choice(words) for _ in range(105))}))
        os_call("POST", "/docs/_bulk", ("\n".join(lines) + "\n").encode(), timeout=120)
    os_call("POST", "/docs/_refresh")
    pid = java_pid("org.opensearch.bootstrap.OpenSearch")
    total = T_OBI + T_SETTLE + T_GAP + T_RESTART + WINDOW + 5
    load = subprocess.Popen(
        [sys.executable, f"{HERE}/osload.py", OS_PASSWORD, str(total), str(SEARCHERS), str(SEARCH_RPS),
         str(BULK_RPS), str(CHURN_RPS), f"{OUT}/{name}-load.json"])
    res, samples = window(name, variant, pid, os_sample)
    direct_stats(res, samples)
    load.wait(timeout=120)
    recs = [r for r in json.load(open(f"{OUT}/{name}-load.json")) if res["t0"] <= r[0] <= res["t1"]]
    lat = sorted(r[1] for r in recs if r[2] == "search" and r[3] == 200)
    res["p99_ms"] = round(lat[int(len(lat) * 0.99) - 1], 1)
    res["p50_ms"] = round(lat[len(lat) // 2], 1)
    res["mean_ms"] = round(sum(lat) / len(lat), 1)
    res["requests_per_s"] = round(len(lat) / (res["t1"] - res["t0"]), 1)
    res["errors"] = sum(1 for r in recs if r[3] != 200)
    res["mb_per_s"] = round(sum(r[4] for r in recs) / 2**20 / (res["t1"] - res["t0"]), 1)
    res["truth"] = {}
    for r in recs:
        res["truth"][r[2]] = res["truth"].get(r[2], 0) + 1
    res["truth"]["sampler"] = len(samples)
    sh("docker", "cp", "server:/usr/share/opensearch/logs/gc.log", f"{OUT}/{name}-gc.log")
    res.update(gc_log(f"{OUT}/{name}-gc.log", res["t0"], res["t1"]))
    return res


EXEC_COLUMNS = ["variant", "heap_mb", "limit_mb", "agent_loaded", "oom_kills", "rss_peak_mb", "cgroup_peak_mb",
                "direct_mb_max", "direct_buffers_max", "consumed_mb", "agent_load_started_s", "attach"]
COLUMNS = ["variant", "agent_loaded", "classes", "direct_mb_mean", "direct_mb_max", "direct_buffers_max",
           "heap_after_gc_mb_mean", "heap_after_gc_mb_max", "eden_mb_mean", "gc_young_per_min", "gc_pause_ms_per_s",
           "gc_pause_mean_ms", "gc_pause_p99_ms", "gc_pause_max_ms", "gc_concurrent_cycles", "gc_full",
           "rss_mb_mean", "rss_mb_max", "cpu_user_cores", "cpu_sys_cores", "requests_per_s", "p50_ms", "p99_ms",
           "mean_ms"]


def main():
    os.makedirs(OUT, exist_ok=True)
    sh("docker", "network", "create", "lab", check=False)
    if APP != "opensearch":
        kafka_setup_files()
    results = []
    global SEQ
    for SEQ, v in enumerate(VARIANTS):
        if v != "A" and not IMAGES[v]:
            print(f"== {v}: no image, skipped")
            continue
        print(f"== {APP} {v} {datetime.datetime.utcnow():%T}", flush=True)
        res = {"kafka": kafka_variant, "opensearch": opensearch_variant, "executors": executors_variant}[APP](v)
        print("RESULT " + json.dumps(res), flush=True)
        results.append(res)
    cleanup()
    json.dump(results, open(f"{OUT}/results.json", "w"), indent=1)
    columns = EXEC_COLUMNS if APP == "executors" else COLUMNS
    lines = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    for r in sorted(results, key=lambda r: r["variant"]):
        lines.append("| " + " | ".join(str(r.get(c, "")) for c in columns) + " |")
    lines.append("")
    for r in sorted(results, key=lambda r: r["variant"]):
        if APP != "executors":
            lines.append(f"{r['variant']}: truth {json.dumps(r.get('truth'))} obi {json.dumps(r.get('obi'))}")
    text = "\n".join(lines)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(f"### {APP}, order {','.join(VARIANTS)}\n\n{text}\n")


main()
