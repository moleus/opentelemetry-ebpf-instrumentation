#!/usr/bin/env python3
"""Requests lost by the service graph with many concurrent and short-lived connections.

The graph counts a request on the client node and on the server node; each side is compared with the
number of requests that the generator made.
"""
import json
import os
import time
import urllib.parse

import run

# name: (connections per target, qps per target, extra parameters, delay of the Go server)
CASES = {
    "c100": (100, 1000, {}, ""),
    "c1000": (500, 1000, {}, ""),
    "c4000": (2000, 2000, {}, ""),
    "c10000": (5000, 2500, {}, ""),
    "c20000": (10000, 2500, {}, ""),
    "inflight3000": (3000, 1000, {}, "3s"),
    "inflight10000": (5000, 2000, {}, "5s"),
    "churn": (250, 1000, {"connection-reuse": "1:20"}, ""),
    "churn-fast": (500, 2000, {"connection-reuse": "1:4"}, ""),
}
SECONDS = 30


def fortio(ip, target, case, out):
    c, qps, extra, delay = CASES[case]
    url = f"http://{target}.web:8080/" + (f"?delay={delay}" if delay and target == "api-go" else "")
    q = urllib.parse.urlencode(dict({"url": url, "qps": qps, "t": f"{SECONDS}s", "c": c, "uniform": "on",
                                     "nocatchup": "on", "p": "50,99", "timeout": "15s"}, **extra))
    raw = run.sh(f"docker exec lab-control-plane curl -s -m 200 'http://{ip}:8080/fortio/rest/run?{q}'", check=False)
    try:
        d = json.loads(raw)
        h = d["DurationHistogram"]
        out[target] = {"count": h["Count"], "ok": d["RetCodes"].get("200", 0), "qps": round(d["ActualQPS"]),
                       "p99": round(h["Percentiles"][-1]["Value"] * 1000, 1), "threads": d["NumThreads"]}
    except (ValueError, KeyError):
        out[target] = {"error": raw[:200]}


def main():
    ips = run.node_ips()
    ip = run.frontend_ip()
    node_of = {n: n for n in ips}
    cases = [c for c in os.environ.get("CASES", "").split(",") if c] or list(CASES)
    for _, name in [(r, n) for r in range(run.ROUNDS) for n in run.NAMES]:
        for case in cases:
            # A fresh agent for each case: full maps of one case must not hide in the next one.
            run.deploy(name)
            time.sleep(45)  # long enough to attach to every process on the client node
            before = run.scrape(ips)
            out = {}
            threads = [run.threading.Thread(target=fortio, args=(ip, t, case, out)) for t in ("api-go", "api-nginx")]
            for t in threads:
                t.start()
            time.sleep(SECONDS * 0.7)
            memory = {n: run.cgroup(n) for n in ("lab-worker", "lab-worker2")}
            for t in threads:
                t.join()
            time.sleep(12)
            after = run.scrape(ips)
            edges = {}
            for (node, metric, labels), v in after.items():
                if metric != "traces_service_graph_request_total":
                    continue
                d = v - before.get((node, metric, labels), 0)
                e = run.pick(labels, "client", "server")
                if d > 0 and ("frontend" in e or "api-" in e):
                    side = {"lab-worker": "server-node", "lab-worker2": "client-node"}.get(node_of[node], node)
                    edges[f"{e}@{side}"] = edges.get(f"{e}@{side}", 0) + int(d)
            ratios = {}
            for t, r in out.items():
                if r.get("count"):
                    for side in ("client-node", "server-node"):
                        ratios[f"{t}@{side}"] = round(edges.get(f"frontend|{t}@{side}", 0) / r["count"], 3)
            other = {k: v for k, v in edges.items() if not k.startswith(("frontend|api-go@", "frontend|api-nginx@"))}
            restarts = run.sh("kubectl -n obi get pods -l app=obi -o jsonpath="
                              "'{.items[*].status.containerStatuses[*].restartCount}'")
            print("CONNS " + json.dumps({"variant": name, "case": case, "ratios": ratios, "load": out, "other": other,
                                         "anon": {n: m["anon"] // run.MB for n, m in memory.items()},
                                         "kernel": {n: m["kernel"] // run.MB for n, m in memory.items()},
                                         "restarts": restarts}), flush=True)


main()
