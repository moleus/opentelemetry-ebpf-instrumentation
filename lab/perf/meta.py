#!/usr/bin/env python3
"""Agent memory and CPU against the number of Kubernetes objects in the cluster, with informers in each
agent or in the central metadata cache."""
import json
import os
import statistics
import time

import run

PODS, SERVICES = int(os.environ.get("PODS", "5000")), 1000


def filler():
    docs = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "filler"}}]
    for i in range(PODS):
        labels = {"app": f"filler-{i % SERVICES}", "app.kubernetes.io/name": f"filler-{i % SERVICES}",
                  "app.kubernetes.io/instance": f"filler-instance-{i % SERVICES}", "pod-template-hash": "7d9f8b6c5d"}
        docs.append({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": f"filler-{i}", "namespace": "filler",
                    "labels": labels, "ownerReferences": []},
                    "spec": {"schedulerName": "none", "containers": [
                        {"name": "main", "image": "registry.k8s.io/pause:3.10",
                         "env": [{"name": f"SETTING_{j}", "value": "x" * 32} for j in range(10)]}]}})
    for i in range(SERVICES):
        docs.append({"apiVersion": "v1", "kind": "Service", "metadata": {"name": f"filler-{i}", "namespace": "filler"},
                     "spec": {"selector": {"app": f"filler-{i}"}, "ports": [{"port": 80}]}})
    with open("/tmp/filler.json", "w") as f:
        json.dump({"apiVersion": "v1", "kind": "List", "items": docs}, f)
    run.sh("kubectl create -f /tmp/filler.json > /dev/null", timeout=1800)


def cache_memory():
    out = []
    for n in run.NODES:
        r = run.sh(f"docker exec {n} bash -c 'for p in $(pgrep -f k8s-cache); do "
                   "d=/sys/fs/cgroup$(awk -F: \"\\$1==0{print \\$3}\" /proc/$p/cgroup); "
                   "awk \"/^anon /{print int(\\$2/1048576)}\" $d/memory.stat; done'", check=False)
        out += [int(x) for x in r.split()]
    return out


def measure(name, objects, ips, ip):
    run.deploy(name)
    threads, _ = run.load(ip, 2000, 100)
    time.sleep(45)
    c0, t0 = {n: run.cgroup(n) for n in run.NODES}, time.time()
    time.sleep(40)
    c1, t1 = {n: run.cgroup(n) for n in run.NODES}, time.time()
    for t in threads:
        t.join()
    time.sleep(8)
    edges = sorted({run.pick(l, "client", "server") for (_, m, l) in run.scrape(ips)
                    if m == "traces_service_graph_request_total"})
    workers = ("lab-worker", "lab-worker2")
    print("META " + json.dumps({
        "variant": name, "objects": objects,
        "cpu_m": round(sum((c1[n]["usage"] - c0[n]["usage"]) / (t1 - t0) / 1000 for n in run.NODES), 1),
        **{k: round(statistics.mean(c1[n][k] for n in workers) / run.MB, 1) for k in ("current", "anon")},
        "cache_anon": cache_memory(), "edges": len(edges),
        "edges_list": [e for e in edges if "api" in e or "frontend" in e]}), flush=True)


def main():
    run.sh("kubectl apply -f lab/net/cache.yaml")
    run.sh("kubectl -n obi rollout status deploy/cache --timeout=300s")
    run.VARIANTS["cache"] = [run.cfg("attributes.kubernetes.meta_cache_address", "cache.obi:50055")]
    run.VARIANTS["lean-cache"] = run.VARIANTS["lean"] + run.VARIANTS["cache"]
    ips, ip = run.node_ips(), run.frontend_ip()
    for objects in (0, PODS):
        if objects:
            filler()
            time.sleep(30)
        for rnd in range(run.ROUNDS):
            for name in ("base", "cache", "lean", "lean-cache"):
                measure(name, objects, ips, ip)


main()
