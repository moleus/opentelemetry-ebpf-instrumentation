#!/usr/bin/env python3
"""Sends a known number of requests through a hostNetwork ingress and compares it with the service graph.

EXPECT=names: the proxy must have its own name; EXPECT=node: it has the name of its node.
"""
import collections
import os
import re
import subprocess
import sys
import time
import urllib.request

HTTP, HTTPS, OUTSIDE = 2000, 1000, 500
PROXY = "ingress-nginx"  # the app.kubernetes.io/name label wins over the name of the Deployment


def sh(cmd):
    return subprocess.run(cmd, shell=True, check=True, capture_output=True, text=True).stdout


nodes = dict(line.split("=") for line in sh(
    "kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}={.status.addresses[?(@.type==\"InternalIP\")].address}{\"\\n\"}{end}'"
).split())
proxy_node = sh("kubectl get nodes -l role=proxy -o jsonpath='{.items[0].metadata.name}'").strip()
proxy_ip = nodes[proxy_node]


def series(metric):
    for node, ip in nodes.items():
        body = urllib.request.urlopen(f"http://{ip}:9465/metrics", timeout=20).read().decode()
        for line in body.splitlines():
            m = re.match(metric + r"\{(.*)\} (\S+)$", line)
            if m:
                yield node, dict(re.findall(r'(\w+)="([^"]*)"', m[1])), float(m[2])


def graph():
    out = collections.Counter()
    for node, l, v in series("traces_service_graph_request_total"):
        out[node, l["client"], l["server"], l.get("client_k8s_namespace_name", ""), l.get("server_k8s_namespace_name", "")] += v
    return out


def from_pod(scheme, n):
    code = ("import http.client,ssl\n"
            "c=ssl._create_unverified_context()\n"
            f"for i in range({n}):\n"
            "  if i%50==0:\n"
            f"    h=http.client.HTTPSConnection('{proxy_ip}',context=c) if '{scheme}'=='https' else http.client.HTTPConnection('{proxy_ip}')\n"
            "  h.request('GET','/api/items/1',headers={'Host':'api.example.test'})\n"
            "  r=h.getresponse();r.read()\n"
            "  assert r.status==200,r.status\n")
    subprocess.run(["kubectl", "-n", "shop", "exec", "-i", "deploy/caller", "--", "python3", "-"], input=code, text=True, check=True)


def warm():
    for _ in range(60):
        from_pod("http", 100)
        time.sleep(2)
        if any(v for (node, *_), v in graph().items() if node == proxy_node):
            return
    sys.exit("the agent of the proxy node reports no graph")


warm()
time.sleep(15)
before = graph()
from_pod("http", HTTP)
from_pod("https", HTTPS)
for _ in range(OUTSIDE):
    urllib.request.urlopen(urllib.request.Request(f"http://{proxy_ip}/api/items/1", headers={"Host": "api.example.test"}), timeout=5).read()
time.sleep(20)
delta = {k: v - before[k] for k, v in graph().items() if v != before[k]}

print("## service graph: node of the agent, client -> server, requests")
for (node, c, s, cn, sn), v in sorted(delta.items()):
    mark = "  <- node name, filtered out later" if c in nodes or s in nodes else ""
    print(f"{node:20s} {c} ({cn}) -> {s} ({sn}): {v:.0f}{mark}")
kept = collections.Counter()
for (_, c, s, *_), v in delta.items():
    if c not in nodes and s not in nodes:
        kept[c, s] += v
print("## kept edges", dict(kept))
print("## network flows of the proxy node, MB")
flows = collections.Counter()
for node, l, v in series("obi_network_flow_bytes_total"):
    side = lambda x: l.get(f"k8s_{x}_owner_name") or l.get(f"{x}_cidr")
    if proxy_node in (l.get("k8s_src_owner_name"), l.get("k8s_dst_owner_name")) or PROXY in (side("src"), side("dst")):
        flows[side("src"), side("dst"), l.get("direction"), l.get("server_port")] += v / 1e6
for k, v in flows.most_common(12):
    print(k, round(v, 2))

print("## address-like names:", [k for k in delta if any(re.fullmatch(r"[\d.]+|[0-9a-f:]*:[0-9a-f:]*", x) for x in k[1:3])])
want = {("caller", PROXY): HTTP + HTTPS, ("incoming", PROXY): OUTSIDE, (PROXY, "backend"): HTTP + HTTPS + OUTSIDE}
if os.environ["EXPECT"] == "node":
    sys.exit(0 if not any(PROXY in k for k in kept) else "the old agent already names the proxy")
bad = {k: (kept[k], n) for k, n in want.items() if abs(kept[k] - n) > 0.02 * n}
print("## got and sent:", {k: (kept[k], n) for k, n in want.items()})
sys.exit(f"wrong counts: {bad}" if bad else 0)
