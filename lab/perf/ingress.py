#!/usr/bin/env python3
"""Requests lost by the service graph, and the BPF map memory, under the load of a busy proxy node:
10000 established connections, 3000 requests in flight and, in one case, 2000 new connections a second.

Prints one "INGRESS {json}" line per measurement.
"""
import json
import os
import re
import statistics
import time
import urllib.parse
import urllib.request

import run

SECONDS = 45
TARGETS = ("api-go", "api-nginx")
# name: new connections per second per target
CASES = {"steady": 0, "churn": 1000}
for scale in (-2, -1):
    run.VARIANTS[f"scale{scale}"] = run.PROD + [run.cfg("ebpf.maps_config.global_scale_factor", scale),
                                                run.cfg("network.cache_max_flows", 10000)]


def fortio(ip, key, target, params, out):
    url = f"http://{target}.web:8080/" + ("?delay=1500ms" if key == target == "api-go" else "")
    q = urllib.parse.urlencode(dict({"url": url, "t": f"{SECONDS}s", "uniform": "on", "nocatchup": "on",
                                     "p": "50,99", "timeout": "15s"}, **params))
    raw = run.sh(f"docker exec lab-control-plane curl -s -m 250 'http://{ip}:8080/fortio/rest/run?{q}'", check=False)
    try:
        d = json.loads(raw)
        h = d["DurationHistogram"]
        out[key] = {"target": target, "count": h["Count"], "ok": d["RetCodes"].get("200", 0),
                    "qps": round(d["ActualQPS"]), "p99": round(h["Percentiles"][-1]["Value"] * 1000, 1),
                    "threads": d["NumThreads"]}
    except (ValueError, KeyError):
        out[key] = {"target": target, "error": raw[:200]}


def client_net():
    """Interface and TCP counters of the load generator's network namespace."""
    raw = run.sh("docker exec lab-worker2 bash -c 'p=$(pgrep -f \"fortio server\" | head -1); "
                 "cat /proc/$p/net/dev /proc/$p/net/snmp /proc/$p/net/sockstat'")
    out = {}
    tcp = [line.split()[1:] for line in raw.splitlines() if line.startswith("Tcp:")]
    values = dict(zip(tcp[0], tcp[1]))
    out["retrans"], out["rsts"] = int(values["RetransSegs"]), int(values["OutRsts"])
    out["tx_bytes"] = next(int(line.split(":")[1].split()[8]) for line in raw.splitlines() if "eth0:" in line)
    out["established"] = int(values["CurrEstab"])
    return out


def map_memory():
    """MiB of BPF maps on the machine (three agents), from the kernel."""
    total, by = 0, {}
    for m in json.loads(run.sh("sudo bpftool -j map show")):
        size = int(m.get("bytes_memlock", 0))
        total += size
        by[m.get("name", "")] = by.get(m.get("name", ""), 0) + size
    top = sorted(by.items(), key=lambda x: -x[1])[:8]
    return round(total / run.MB, 1), {k: round(v / run.MB, 1) for k, v in top}


def fill(series):
    """The fullest LRU maps on the client and server nodes: entries / max_entries."""
    used, cap = {}, {}
    for (node, name, labels), v in series.items():
        if "map" not in name or node == "lab-control-plane":
            continue
        d = dict(labels)
        key = (node, d.get("map_name", ""), d.get("map_id", ""))
        if re.search(r"max_entries", name):
            cap[key] = v
        elif re.search(r"map_entries", name):
            used[key] = v
    out = {}
    for key, v in used.items():
        if cap.get(key):
            k = f"{key[1]}@{key[0]}"
            out[k] = max(out.get(k, 0), round(v / cap[key], 2))
    return dict(sorted(out.items(), key=lambda x: -x[1])[:10])


def measure(name, case, rnd, ips, ip):
    run.deploy(name)
    time.sleep(45)
    before, net0 = run.scrape(ips), client_net()
    t0, c0 = time.time(), {n: run.cgroup(n) for n in run.NODES}
    out, threads = {}, []
    for t in TARGETS:
        threads.append(run.threading.Thread(target=fortio, args=(ip, t, t, {"c": 5000, "qps": 2000}, out)))
        if CASES[case]:
            params = {"c": 64, "qps": CASES[case], "H": "Connection: close"}
            threads.append(run.threading.Thread(target=fortio, args=(ip, t + "-new", t, params, out)))
    for t in threads:
        t.start()
    time.sleep(SECONDS * 0.7)
    mid_net, mid = client_net(), run.scrape(ips)
    memory, top = map_memory()
    for t in threads:
        t.join()
    time.sleep(12)
    t1, c1 = time.time(), {n: run.cgroup(n) for n in run.NODES}
    after, net1 = run.scrape(ips), client_net()

    edges, flow_bytes, ignored, dropped = {}, 0, 0, {}
    for (node, metric, labels), v in after.items():
        d = v - before.get((node, metric, labels), 0)
        if d <= 0:
            continue
        lab = dict(labels)
        if metric == "traces_service_graph_request_total" and lab.get("client") == "frontend":
            side = {"lab-worker": "server", "lab-worker2": "client"}.get(node, node)
            edges[f"{lab.get('server')}@{side}"] = edges.get(f"{lab.get('server')}@{side}", 0) + d
        elif metric == "obi_network_flow_bytes_total" and node == "lab-worker2" and lab.get("k8s_src_owner_name") == "frontend":
            flow_bytes += d
        elif "ignored_packets" in metric:
            ignored += d
        elif "drop" in metric:
            dropped[metric] = dropped.get(metric, 0) + d
    ratios = {}
    for t in TARGETS:
        made = sum(r.get("count", 0) for r in out.values() if r["target"] == t)
        for side in ("client", "server"):
            ratios[f"{t}@{side}"] = round(edges.get(f"{t}@{side}", 0) / made, 3) if made else None
    row = {"variant": name, "case": case, "round": rnd, "ratios": ratios, "load": out,
           "established": mid_net["established"], "retrans": net1["retrans"] - net0["retrans"],
           "rsts": net1["rsts"] - net0["rsts"],
           "flow_bytes_ratio": round(flow_bytes / max(1, net1["tx_bytes"] - net0["tx_bytes"]), 3),
           "ignored_packets": ignored, "dropped": dropped, "maps_mib_three_agents": memory, "maps_top": top,
           "fill": fill(mid), "cpu_m": round(sum(c1[n]["usage"] - c0[n]["usage"] for n in run.NODES) / (t1 - t0) / 1000),
           "kernel_mib": {n: c1[n]["kernel"] // run.MB for n in run.NODES},
           "anon_mib": {n: c1[n]["anon"] // run.MB for n in run.NODES},
           "restarts": run.sh("kubectl -n obi get pods -l app=obi -o jsonpath="
                              "'{.items[*].status.containerStatuses[*].restartCount}'")}
    print("INGRESS " + json.dumps(row), flush=True)
    return row


def main():
    ips = run.node_ips()
    ip = run.frontend_ip()
    rows = []
    for rnd in range(run.ROUNDS):
        for name in (run.NAMES if rnd % 2 == 0 else run.NAMES[::-1]):
            for case in CASES:
                rows.append(measure(name, case, rnd, ips, ip))
        print("\n## median [min..max] over rounds: variant case side-ratios maps_MiB_three_agents cpu_m")
        for name in run.NAMES:
            for case in CASES:
                rs = [r for r in rows if r["variant"] == name and r["case"] == case]
                if rs:
                    parts = [f"{k}={run.med([r['ratios'][k] for r in rs], 3)}" for k in rs[0]["ratios"]]
                    print("SUM", name, case, *parts, run.med([r["maps_mib_three_agents"] for r in rs]),
                          run.med([r["cpu_m"] for r in rs], 0), "flow_bytes_ratio",
                          run.med([r["flow_bytes_ratio"] for r in rs], 3), "retrans", sum(r["retrans"] for r in rs),
                          "rsts", sum(r["rsts"] for r in rs), flush=True)


main()
