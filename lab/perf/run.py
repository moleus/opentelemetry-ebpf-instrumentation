#!/usr/bin/env python3
"""CPU, memory and added latency of obi-agent under a constant load, one variant against another.

Environment: VARIANTS (comma-separated names of VARIANTS), ROUNDS, RATES, DURATION, IMAGE, PROFILE
(variants whose CPU profile is printed in the first round). Prints one "RESULT {json}" line per
measurement and the summary tables at the end.
"""
import copy
import gzip
import json
import os
import re
import statistics
import subprocess
import threading
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
IMAGE = os.environ["IMAGE"]
NAMES = os.environ.get("VARIANTS", "base").split(",")
ROUNDS = int(os.environ.get("ROUNDS", "3"))
RATES = [int(x) for x in os.environ.get("RATES", "500,2000,5000").split(",")]
DURATION = int(os.environ.get("DURATION", "40"))
PROFILE = os.environ.get("PROFILE", "").split(",")
SCRAPE = os.environ.get("SCRAPE", "1") == "1"
SCRAPE_EVERY = int(os.environ.get("SCRAPE_EVERY", "15"))
CONNS = int(os.environ.get("CONNS", "8"))
# Before the measurements, many short connections fill the connection maps.
CHURN = int(os.environ.get("CHURN", "0"))
MB = 1024 * 1024
SIZES_SEEN = {}
LAST = {}
NODES = ["lab-control-plane", "lab-worker", "lab-worker2"]

BASE_CONFIG = {
    "log_level": "info",
    "javaagent": {"enabled": True},
    "nodejs": {"enabled": False},
    "discovery": {
        "instrument": [{"k8s_namespace": "*"}],
        "exclude_instrument": [{"k8s_namespace": "{kube-system,obi,local-path-storage}"}],
    },
    "attributes": {"kubernetes": {"enable": True, "cluster_name": "cluster-a"}},
    "routes": {"unmatched": "heuristic"},
    "metrics": {"features": ["application_red", "application_service_graph", "application_span_otel", "network"]},
    "prometheus_export": {"port": 9465, "path": "/metrics", "instrumentations": ["http", "kafka"]},
    "otel_traces_export": {"sampler": {"name": "always_on"}, "endpoint": "http://otelcol.obi:4317",
                           "protocol": "grpc", "instrumentations": ["http", "kafka"]},
    "ebpf": {
        "context_propagation": "disabled",
        "track_request_headers": True,
        "buffer_sizes": {"http": 8192, "kafka": 8192},
        "maps_config": {"global_scale_factor": -2},
        "payload_extraction": {"http": {"enrichment": {
            "enabled": True,
            "policy": {"default_action": {"headers": "exclude", "body": "exclude"}, "obfuscation_string": "***"},
            "rules": [{"action": "include", "type": "headers", "scope": "all",
                       "match": {"patterns": ["host"], "case_sensitive": False}}],
        }}},
    },
}
BASE_ENV = {
    "GOGC": "50",
    "GOMEMLIMIT": "358MiB",
    "OBI_AGENT_PPROF": "1",
    "OTEL_EBPF_KUBE_METADATA_ENABLE": "true",
    "OTEL_EBPF_INTERNAL_METRICS_EXPORTER": "prometheus",
    "OTEL_EBPF_INTERNAL_METRICS_PROMETHEUS_PORT": "9465",
    "OTEL_EBPF_EXCLUDE_OTEL_INSTRUMENTED_SERVICES": "false",
}

DELETE = object()


def cfg(path, value):
    def apply(v):
        d = v["config"]
        keys = path.split(".")
        for k in keys[:-1]:
            d = d.setdefault(k, {})
        if value is DELETE:
            d.pop(keys[-1], None)
        else:
            d[keys[-1]] = value
    return apply


def env(name, value):
    return lambda v: v["env"].__setitem__(name, value)


def features(*names):
    return cfg("metrics.features", list(names))


def ratio(r, limit=200):
    def apply(v):
        v["ratio"], v["limit"] = r, limit
    return apply


RED, GRAPH, SPAN, NET = "application_red", "application_service_graph", "application_span_otel", "network"
# This build writes the service graph only together with a span metrics feature; the sizes are the cheapest one.
SIZES = "application_span_sizes"
VARIANTS = {
    "none": [],
    "base": [],
    "no-span": [features(RED, GRAPH, NET)],
    "no-red": [features(GRAPH, SPAN, NET)],
    "graph-only": [features(GRAPH)],
    "graph-net": [features(GRAPH, NET)],
    "no-network": [features(RED, GRAPH, SPAN)],
    "buf1024": [cfg("ebpf.buffer_sizes", {"http": 1024, "kafka": 1024})],
    "buf0": [cfg("ebpf.buffer_sizes", DELETE)],
    "no-track-headers": [cfg("ebpf.track_request_headers", False)],
    "no-enrich": [cfg("ebpf.payload_extraction", DELETE)],
    "routes-wildcard": [cfg("routes.unmatched", "wildcard")],
    "routes-unset": [cfg("routes.unmatched", "unset")],
    "scale-3": [cfg("ebpf.maps_config.global_scale_factor", -3)],
    "scale0": [cfg("ebpf.maps_config.global_scale_factor", 0)],
    "inst-all": [cfg("prometheus_export.instrumentations", ["*"]), cfg("otel_traces_export.instrumentations", ["*"])],
    "skip-go": [env("OTEL_EBPF_SKIP_GO_SPECIFIC_TRACERS", "true")],
    "no-javaagent": [cfg("javaagent.enabled", False)],
    "gogc100": [env("GOGC", "100")],
    "gogc25": [env("GOGC", "25")],
    "maxprocs1": [env("GOMAXPROCS", "1")],
    "maxprocs2": [env("GOMAXPROCS", "2")],
    "wakeup1": [cfg("ebpf.wakeup_len", 1)],
    "wakeup4000": [cfg("ebpf.wakeup_len", 4000)],
    "batch1000": [cfg("ebpf.batch_length", 1000)],
    "high-volume": [cfg("ebpf.high_request_volume", True)],
    "net-sample10": [cfg("network.sampling", 10)],
    "net-cache30s": [cfg("network.cache_active_timeout", "30s")],
    "net-egress": [cfg("network.direction", "egress")],
    "net-tc": [cfg("network.source", "tc")],
    "no-export": [cfg("otel_traces_export", DELETE)],
    "ratio001": [ratio(0.01)],
    "ratio01": [ratio(0.1)],
    "ratio1": [ratio(1)],
    "ratio1-nolimit": [ratio(1, 1000000)],
    "span-sizes": [features(RED, GRAPH, SIZES, NET)],
    "http0": [cfg("ebpf.buffer_sizes", {"kafka": 8192})],
}
# The settings that saved CPU or memory one by one, together.
LEAN = [features(RED, GRAPH, SIZES, NET), cfg("ebpf.buffer_sizes", {"kafka": 8192}), cfg("ebpf.payload_extraction", DELETE),
        cfg("ebpf.maps_config.global_scale_factor", -3), cfg("ebpf.batch_length", 1000), cfg("ebpf.wakeup_len", 4000),
        env("GOGC", "100"), env("GOMAXPROCS", "2")]
NO_EXPORT = cfg("otel_traces_export", DELETE)
SKIP_GO = env("OTEL_EBPF_SKIP_GO_SPECIFIC_TRACERS", "true")
VARIANTS.update({
    "lean": LEAN + [NO_EXPORT],
    "lean-go": LEAN + [NO_EXPORT, SKIP_GO],
    "lean-spans": LEAN + [ratio(0.01)],
    "lean-maxprocs1": LEAN + [NO_EXPORT, env("GOMAXPROCS", "1")],
    "skip-go-scale-3": [SKIP_GO, cfg("ebpf.maps_config.global_scale_factor", -3)],
})


def image(tag):
    return lambda v: v.__setitem__("image", "ghcr.io/moleus/obi-agent:" + tag)


def limit(value):
    return lambda v: v.__setitem__("memory", value)


REBASE, CACHED = image("44718de21"), image("7fa2dbbd7")
VARIANTS.update({
    "lean-spanotel": LEAN + [NO_EXPORT, features(RED, GRAPH, SPAN, NET)],
    "blackbox-off": [cfg("ebpf.disable_black_box_cp", True)],
    "buckets-few": [cfg("prometheus_export.buckets", {"duration_histogram": [0.01, 0.1, 1, 10]})],
    "excl-broker": [cfg("discovery.exclude_instrument", [{"k8s_namespace": "{kube-system,obi,local-path-storage,kafka}"}])],
    "gogc200": [env("GOGC", "200")],
    "flows1000": [cfg("network.cache_max_flows", 1000)],
    "img": [REBASE],
    "img-cache": [CACHED],
    "lean-img": LEAN + [NO_EXPORT, REBASE],
    "lean-img-cache": LEAN + [NO_EXPORT, CACHED],
})

# Cumulative steps, first the ones that lose nothing. s1-s5 lose nothing in metrics and spans.
PGO = image("c0c944908")
BATCH = [cfg("ebpf.batch_length", 1000), cfg("ebpf.wakeup_len", 4000)]
S1 = [REBASE, env("GOGC", "100")]
S2 = S1 + [env("GOMAXPROCS", "2")]
S3 = S2 + BATCH
S4 = S3 + [CACHED]
S5 = S4 + [PGO]
S6 = S5 + [cfg("ebpf.payload_extraction", DELETE)]
S7 = S6 + [cfg("ebpf.buffer_sizes", {"kafka": 8192})]
S8 = S7 + [NO_EXPORT]
CONFIG_LOSSLESS = [env("GOGC", "100"), env("GOMAXPROCS", "2")] + BATCH
CONFIG_FULL = CONFIG_LOSSLESS + [cfg("ebpf.payload_extraction", DELETE), cfg("ebpf.buffer_sizes", {"kafka": 8192}),
                                 NO_EXPORT]
VARIANTS.update({
    "img-base": [REBASE], "s1-gogc": S1, "s2-maxprocs": S2, "s3-batch": S3, "s4-cache": S4, "s5-pgo": S5,
    "s6-no-enrich": S6, "s7-http0": S7, "s8-no-export": S8, "full-spans": S7 + [ratio(0.01)],
    "config-lossless": CONFIG_LOSSLESS, "config-full": CONFIG_FULL,
    "full-nobatch": S8 + [cfg("ebpf.batch_length", 100), cfg("ebpf.wakeup_len", DELETE)],
    "full-inst-all": S8 + [cfg("prometheus_export.instrumentations", ["*"])],
    # The same without the two settings that cost memory: GOGC stays 50 and batch_length stays 100.
    "flat-lossless": [CACHED, env("GOMAXPROCS", "2"), cfg("ebpf.wakeup_len", 4000)],
    "flat-full": [CACHED, env("GOMAXPROCS", "2"), cfg("ebpf.wakeup_len", 4000),
                  cfg("ebpf.payload_extraction", DELETE), cfg("ebpf.buffer_sizes", {"kafka": 8192}), NO_EXPORT],
    "gogc100-full": S8 + [cfg("ebpf.batch_length", 100)],
    "internal-off": S8 + [env("OTEL_EBPF_INTERNAL_METRICS_EXPORTER", "disabled")],
})


# The settings of the deployed agent, then one change at a time.
def one_bucket(v):
    cfg("prometheus_export.buckets", {"duration_histogram": [60]})(v)


PROD = [REBASE, env("GOGC", "100")] + BATCH
BPFM_OFF = env("OTEL_EBPF_BPF_METRIC_SCRAPE_INTERVAL", "0")
CTX_OFF = env("OTEL_EBPF_PROCESS_CONTEXT_POLL_INTERVAL", "0")
POLL30 = env("OTEL_EBPF_DISCOVERY_POLL_INTERVAL", "30s")
FAMILIES = [features(RED, GRAPH, SIZES, NET), cfg("prometheus_export.instrumentations", ["kafka"])]
ALL_ENV = PROD + [BPFM_OFF, CTX_OFF, POLL30, one_bucket] + FAMILIES
NEW = image(os.environ.get("NEW_TAG", "none"))
METRICS_ONLY = [cfg("ebpf.payload_extraction", DELETE), cfg("ebpf.buffer_sizes", {"kafka": 8192}), NO_EXPORT]
VARIANTS.update({
    "p-base": PROD, "p-bpfm": PROD + [BPFM_OFF], "p-ctx": PROD + [CTX_OFF], "p-poll": PROD + [POLL30],
    "p-fam": PROD + FAMILIES, "p-bkt": PROD + [one_bucket], "p-env": ALL_ENV, "p-code": PROD + [NEW],
    "p-new": ALL_ENV + [NEW, features(RED, GRAPH, NET)],
    "p-pgo": PROD + [image("a954e596a")],
    "m-base": PROD + METRICS_ONLY, "m-new": ALL_ENV + METRICS_ONLY + [NEW, features(RED, GRAPH)],
    # The same without network flows.
    "g-base": PROD + [features(RED, GRAPH, SPAN)],
    "g-new": ALL_ENV + [NEW, features(RED, GRAPH)],
    "g-m-base": PROD + METRICS_ONLY + [features(RED, GRAPH, SPAN)],
})


def sh(cmd, check=True, timeout=900):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f"{cmd}\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}")
    return r.stdout


def node_ips():
    out = sh("kubectl get nodes -o json")
    return {n["metadata"]["name"]: next(a["address"] for a in n["status"]["addresses"] if a["type"] == "InternalIP")
            for n in json.loads(out)["items"]}


def variant(name):
    v = {"config": copy.deepcopy(BASE_CONFIG), "env": dict(BASE_ENV), "ratio": 0, "limit": 200}
    for change in VARIANTS[name]:
        change(v)
    return v


def manifest(name):
    v = variant(name)
    rules = (f"default: {{ratio: {v['ratio']}, errors: false}}\n    "
             f"limits: {{spans_per_second: {v['limit']}, burst: {2 * v['limit']}}}")
    envs = [{"name": k, "value": val} for k, val in v["env"].items()]
    y = open(f"{HERE}/obi.yaml").read()
    y = y.replace("__RULES__", rules).replace("__CONFIG__", json.dumps(v["config"]))
    y = y.replace("__ENV__", json.dumps(envs)).replace("__IMAGE__", v.get("image", IMAGE))
    y = y.replace("memory: 768Mi", "memory: " + v.get("memory", "768Mi"))
    path = "/tmp/obi.yaml"
    open(path, "w").write(y)
    return path


def stop_agent():
    sh("kubectl -n obi delete ds obi --ignore-not-found --wait=true")
    end = time.time() + 90
    while time.time() < end and any(sh(f"docker exec {n} pgrep -x obi", check=False).strip() for n in NODES):
        time.sleep(1)


def deploy(name):
    stop_agent()
    if name != "none":
        sh(f"kubectl apply -f {manifest(name)}")
        r = subprocess.run("kubectl -n obi rollout status ds/obi --timeout=200s", shell=True)
        if r.returncode:
            print(sh("kubectl -n obi logs ds/obi --all-pods=true --tail=40", check=False))
            raise RuntimeError(f"agent of {name} is not ready")
    # Consumers join their group again, so that every variant sees the join.
    sh("kubectl -n billing rollout restart deploy")
    sh("kubectl -n billing rollout status deploy --timeout=200s")


def frontend_ip():
    return sh("kubectl -n shop get pod -l app=frontend -o jsonpath='{.items[0].status.podIP}'").strip()


def churn(ip, seconds):
    for t in ("api-go", "api-nginx"):
        q = urllib.parse.urlencode({"url": f"http://{t}.web:8080/", "qps": 1500, "t": f"{seconds}s", "c": 32,
                                    "H": "Connection: close"})
        sh(f"docker exec lab-control-plane curl -s -m {seconds + 60} 'http://{ip}:8080/fortio/rest/run?{q}'")


def fortio(ip, target, qps, seconds, out):
    q = urllib.parse.urlencode({
        "url": f"http://{target}.web:8080/", "qps": qps, "t": f"{seconds}s", "c": CONNS, "uniform": "on",
        "nocatchup": "on", "p": "50,90,99,99.9", "r": "0.00005"})
    raw = sh(f"docker exec lab-control-plane curl -s -m {seconds + 60} 'http://{ip}:8080/fortio/rest/run?{q}'")
    d = json.loads(raw)
    h = d["DurationHistogram"]
    ms = {f"p{p['Percentile']:g}": round(p["Value"] * 1000, 3) for p in h["Percentiles"]}
    out[target] = dict(ms, max=round(h["Max"] * 1000, 3), count=h["Count"], qps=round(d["ActualQPS"]),
                       errors=h["Count"] - d["RetCodes"].get("200", 0))


def load(ip, rate, seconds):
    out = {}
    threads = [threading.Thread(target=fortio, args=(ip, t, rate // 2, seconds, out)) for t in ("api-go", "api-nginx")]
    for t in threads:
        t.start()
    return threads, out


CGROUP = r'''p=$(pgrep -x obi | head -1); d=/sys/fs/cgroup$(awk -F: '$1==0{print $3}' /proc/$p/cgroup)
echo "usage $(awk '/^usage_usec/{print $2}' $d/cpu.stat)"; echo "current $(cat $d/memory.current)"
awk '/^(anon|kernel|file) /{print $1, $2}' $d/memory.stat'''


def cgroup(node):
    r = subprocess.run(["docker", "exec", node, "bash", "-c", CGROUP], capture_output=True, text=True, check=True)
    return {k: int(v) for k, v in (line.split() for line in r.stdout.splitlines())}


def host():
    """Busy CPU seconds of the machine and the run time of all BPF programs."""
    f = [int(x) for x in open("/proc/stat").readline().split()[1:]]
    busy = (sum(f[:8]) - f[3] - f[4]) / os.sysconf("SC_CLK_TCK")
    progs = json.loads(sh("sudo bpftool -j prog show"))
    return {"t": time.time(), "busy": busy, "bpf": {p["id"]: p.get("run_time_ns", 0) for p in progs},
            "names": {p["id"]: p.get("type", "") + ":" + p.get("name", "") for p in progs}}


LINE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})? (\S+)')
LABEL = re.compile(r'([a-zA-Z0-9_]+)="((?:[^"\\]|\\.)*)"')


def scrape(ips):
    series = {}
    for node, ip in ips.items():
        for port in (9465, 9466):
            # Compressed, as vmagent asks for it.
            req = urllib.request.Request(f"http://{ip}:{port}/metrics", headers={"Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
            SIZES_SEEN[port] = len(raw)
            text = raw.decode()
            for line in text.splitlines():
                m = LINE.match(line)
                if not m:
                    continue
                name = m.group(1)
                if port == 9466 and not name.startswith("obi_agent_"):
                    continue
                series[(node, name, tuple(LABEL.findall(m.group(2) or "")))] = float(m.group(3))
    LAST.clear()
    LAST.update(series)
    return series


def pick(labels, *keys):
    d = dict(labels)
    return "|".join(d.get(k, "") for k in keys)


def check(before, after):
    """What the metrics of one measurement window contain."""
    graph, topics, flows, red, spanm, spans = {}, {}, {}, {}, {}, {}
    for key, value in after.items():
        _, name, labels = key
        delta = value - before.get(key, 0)
        if delta <= 0:
            continue
        if name == "traces_service_graph_request_total":
            k = pick(labels, "client", "server")
            graph[k] = graph.get(k, 0) + delta
        elif name.startswith("messaging_") and name.endswith("_count"):
            k = pick(labels, "service_name", "messaging_operation_name", "messaging_destination_name",
                     "messaging_consumer_group_name")
            topics[k] = topics.get(k, 0) + delta
        elif name == "obi_network_flow_bytes_total":
            k = pick(labels, "k8s_src_owner_name", "k8s_dst_owner_name")
            flows[k] = flows.get(k, 0) + delta
        elif re.match(r"(http|rpc)_(server|client)_.*duration_seconds_count", name):
            k = name + "|" + pick(labels, "service_name", "rpc_method")
            red[k] = red.get(k, 0) + delta
        elif name.startswith("traces_span") and name.endswith(("_total", "_count")):
            spanm[name] = spanm.get(name, 0) + delta
        elif name.startswith("obi_agent_spans"):
            spans[name] = spans.get(name, 0) + delta
    return {"graph": graph, "topics": topics, "flows": flows, "red": red, "spanm": spanm, "spans": spans,
            "series": len(after)}


def measure(name, rate, rnd, ips, ip):
    res = {"kind": "m", "variant": name, "rate": rate, "round": rnd}
    agent = name != "none"
    before = scrape(ips) if agent else {}
    threads, lat = [], {}
    if rate:
        threads, lat = load(ip, rate, DURATION + 10)
    stop = threading.Event()

    def scraper():
        while not stop.wait(SCRAPE_EVERY):
            scrape(ips)
    if agent and SCRAPE:
        threading.Thread(target=scraper, daemon=True).start()
    time.sleep(6)
    c0 = {n: cgroup(n) for n in NODES} if agent else {}
    h0 = host()
    time.sleep(DURATION)
    c1 = {n: cgroup(n) for n in NODES} if agent else {}
    h1 = host()
    for t in threads:
        t.join()
    seconds = h1["t"] - h0["t"]
    stop.set()
    if agent:
        entries = {k: v for k, v in LAST.items() if k[1] == "obi_bpf_map_entries"}
        res["map_series"], res["map_entries"] = len(entries), int(sum(entries.values()))
    res["exposition_kib"] = {str(k): v // 1024 for k, v in SIZES_SEEN.items()}
    res["node_cores"] = round((h1["busy"] - h0["busy"]) / seconds, 3)
    res["bpf_mcores"] = round(sum(v - h0["bpf"].get(i, 0) for i, v in h1["bpf"].items()) / seconds / 1e6, 1)
    res["latency"] = lat
    by = {}
    for i, v in h1["bpf"].items():
        by[h1["names"][i]] = by.get(h1["names"][i], 0) + (v - h0["bpf"].get(i, 0)) / seconds / 1e6
    res["bpf_top"] = {k: round(v, 1) for k, v in sorted(by.items(), key=lambda x: -x[1])[:12]}
    if agent:
        cpu = {n: (c1[n]["usage"] - c0[n]["usage"]) / seconds / 1000 for n in NODES}
        res["cpu_m"] = round(sum(cpu.values()), 1)
        res["cpu_by_node"] = {n: round(v, 1) for n, v in cpu.items()}
        for k in ("current", "anon", "kernel"):
            # Mean of the two workers.
            res[k] = round((c1["lab-worker"][k] + c1["lab-worker2"][k]) / 2 / MB, 1)
        time.sleep(8)
        res.update(check(before, scrape(ips)))
        if rate:
            # The graph counts each request on the client and on the server side.
            res["graph_ratio"] = {t: round(res["graph"].get("frontend|" + t, 0) / (2 * lat[t]["count"]), 3) for t in lat}
    print("RESULT " + json.dumps(res), flush=True)
    return res


def profile(name, ips, ip):
    os.makedirs("/tmp/prof", exist_ok=True)
    threads, _ = load(ip, max(RATES), 40)
    time.sleep(5)
    files = {}

    def get(node):
        path = f"/tmp/prof/{name}-{node}.pprof"
        urllib.request.urlretrieve(f"http://{ips[node]}:9466/debug/pprof/profile?seconds=30", path)
        files[node] = path
    ps = [threading.Thread(target=get, args=(n,)) for n in ("lab-worker", "lab-worker2")]
    for p in ps:
        p.start()
    for p in ps + threads:
        p.join()
    for node, path in files.items():
        print(f"### CPU profile {name} {node}: flat")
        print(sh(f"go tool pprof -top -nodecount=35 {path} 2>/dev/null", check=False))
        print(f"### CPU profile {name} {node}: cumulative")
        print(sh(f"go tool pprof -top -cum -nodecount=60 {path} 2>/dev/null", check=False), flush=True)


def kernel_report(name):
    """BPF programs by run time (with their run count) and BPF maps by locked memory, on the whole machine."""
    threads, _ = load(frontend_ip(), 5000, 20)
    time.sleep(3)
    a = json.loads(sh("sudo bpftool -j prog show"))
    time.sleep(10)
    b = json.loads(sh("sudo bpftool -j prog show"))
    for t in threads:
        t.join()
    before = {p["id"]: p for p in a}
    by = {}
    for p in b:
        o = before.get(p["id"], {})
        k = p.get("type", "") + ":" + p.get("name", "")
        t, n = by.get(k, (0, 0))
        by[k] = (t + p.get("run_time_ns", 0) - o.get("run_time_ns", 0), n + p.get("run_cnt", 0) - o.get("run_cnt", 0))
    print(f"### BPF programs at 5000 rps, {name}: mcores, runs/s, ns/run")
    for k, (t, n) in sorted(by.items(), key=lambda x: -x[1][0])[:18]:
        print(f"prog {name} {k} {t / 10e6:.1f} {n / 10:.0f} {t / n if n else 0:.0f}")
    maps = {}
    for m in json.loads(sh("sudo bpftool -j map show")):
        k = m.get("name", "")
        size, count, entries = maps.get(k, (0, 0, 0))
        maps[k] = (size + int(m.get("bytes_memlock", 0)), count + 1, max(entries, m.get("max_entries", 0)))
    print(f"### BPF maps {name}: MiB locked (all agents), copies, max entries; total "
          f"{sum(v[0] for v in maps.values()) / MB:.0f}")
    for k, (size, count, entries) in sorted(maps.items(), key=lambda x: -x[1][0])[:25]:
        print(f"map {name} {k} {size / MB:.1f} {count} {entries}", flush=True)


def med(values, digits=1):
    if not values:
        return "-"
    return f"{statistics.median(values):.{digits}f} [{min(values):.{digits}f}..{max(values):.{digits}f}]"


def summary(results):
    print("\n## CPU and memory: median [min..max] over rounds")
    print("variant rate agent_mcores bpf_mcores machine_cores anon_MiB kernel_MiB current_MiB series map_entries map_series")
    for name in NAMES:
        for rate in [0] + RATES:
            rs = [r for r in results if r["variant"] == name and r["rate"] == rate]
            if rs:
                print(name, rate, *(med([r[k] for r in rs if k in r], 2 if k == "node_cores" else 1)
                                    for k in ("cpu_m", "bpf_mcores", "node_cores", "anon", "kernel", "current", "series", "map_entries", "map_series")),
                      sep=" | ")
    print("\n## Latency, ms: median [min..max] over rounds")
    print("variant rate target p50 p99 p99.9 max qps errors")
    for name in NAMES:
        for rate in RATES:
            rs = [r for r in results if r["variant"] == name and r["rate"] == rate]
            for t in ("api-go", "api-nginx"):
                ls = [r["latency"][t] for r in rs if t in r["latency"]]
                if ls:
                    print(name, rate, t, *(med([x[k] for x in ls], 3) for k in ("p50", "p99", "p99.9", "max")),
                          med([x["qps"] for x in ls], 0), sum(x["errors"] for x in ls), sep=" | ")
    print("\n## What stays, compared with base (all rates and rounds together)")
    keys = ("graph", "topics", "flows", "red", "spanm", "spans")

    def total(name, key):
        out = {}
        for r in results:
            if r["variant"] == name:
                for k, v in r.get(key, {}).items():
                    out[k] = out.get(k, 0) + v
        return out
    for name in NAMES:
        if name == "none":
            continue
        for key in keys:
            mine, ref = total(name, key), total(NAMES[0], key)
            lost = sorted(set(ref) - set(mine))
            new = sorted(set(mine) - set(ref))
            part = sum(mine.values()) / sum(ref.values()) if ref else 0
            print(f"{name} {key}: series={len(mine)} base={len(ref)} volume_ratio={part:.3f} "
                  f"lost={lost[:30]} new={new[:12]}")
    print("\n## Requests seen by the graph / requests made (min over rounds); topics read by the many-topic consumer")
    for name in NAMES:
        for rate in RATES:
            rs = [r for r in results if r["variant"] == name and r["rate"] == rate and "graph_ratio" in r]
            if rs:
                print(name, rate, min(min(r["graph_ratio"].values()) for r in rs), sep=" | ")
        many = {k for k in total(name, "topics") if "process" in k and "multi" in k}
        print(name, "topics read by the many-topic consumer:", len(many))
    for key in ("graph", "topics", "flows", "red", "spanm", "spans"):
        print(f"\n### {NAMES[0]} {key}")
        for k, v in sorted(total(NAMES[0], key).items()):
            print(f"  {k} {v:.0f}")


def main():
    ips = node_ips()
    ip = frontend_ip()
    sh("sudo sysctl -w kernel.bpf_stats_enabled=1")
    results = []
    for rnd in range(ROUNDS):
        # Another order in each round, so that no variant always follows the same one.
        k = (rnd * max(1, len(NAMES) // max(1, ROUNDS)) + int(os.environ.get("OFFSET", "0"))) % len(NAMES)
        for name in NAMES[k:] + NAMES[:k]:
            print(f"### round {rnd} variant {name}", flush=True)
            deploy(name)
            threads, _ = load(ip, 2000, 30)
            for t in threads:
                t.join()
            if CHURN:
                churn(ip, CHURN)
                time.sleep(10)
            for rate in [0] + RATES:
                results.append(measure(name, rate, rnd, ips, ip))
            if rnd == 0 and name != "none":
                kernel_report(name)
            if rnd == 0 and name in PROFILE:
                profile(name, ips, ip)
            if name != "none":
                restarts = sh("kubectl -n obi get pods -l app=obi -o jsonpath='{.items[*].status.containerStatuses[*].restartCount}'")
                errors = sh("kubectl -n obi logs ds/obi --all-pods=true --tail=-1 | grep -E 'level=(WARN|ERROR)' "
                            "| cut -c1-250 | sed -E 's/time=[^ ]+ //' | sort | uniq -c | sort -rn | head -8", check=False)
                print(f"restarts={restarts}\n{errors}", flush=True)
        summary(results)


if __name__ == "__main__":
    main()
