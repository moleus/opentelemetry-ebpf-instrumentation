"""Lab: what OBI network metrics count, against the interface counters of the pods."""
import json
import os
import re
import subprocess
import sys
import time

SIZE = 100 * 1024 * 1024
IMAGE = os.environ["IMAGE"]
CACHE = os.environ.get("CACHE") == "1"
ONLY = os.environ.get("ONLY")
HERE = os.path.dirname(os.path.abspath(__file__))


def sh(*cmd, data=None, check=True):
    r = subprocess.run(cmd, input=data, capture_output=True, text=True)
    if check and r.returncode != 0:
        sys.exit(f"{' '.join(cmd)}\n{r.stdout}\n{r.stderr}")
    return r.stdout.strip()


def kubectl(*args, **kw):
    return sh("kubectl", *args, **kw)


def pod(ns, app):
    items = json.loads(kubectl("-n", ns, "get", "pod", "-l", f"app={app}", "-o", "json"))["items"]
    return items[0]["metadata"]["name"], items[0]["status"]["podIP"]


def nodes():
    items = json.loads(kubectl("get", "nodes", "-o", "json"))["items"]
    return {n["metadata"]["name"]: [a["address"] for a in n["status"]["addresses"] if a["type"] == "InternalIP"][0]
            for n in items}


def counter(where, name):
    ns, p = where
    return int(kubectl("-n", ns, "exec", p, "--", "cat", f"/sys/class/net/eth0/statistics/{name}"))


SEND = """import socket,sys
s=socket.create_connection((sys.argv[1],int(sys.argv[2])),10)
b=b'x'*65536
n=int(sys.argv[3])
while n:
    k=min(n,len(b)); s.sendall(b[:k]); n-=k
s.shutdown(socket.SHUT_WR)
s.recv(1)
"""


def start_outside():
    sh("docker", "run", "-d", "--name", "outside", "--network", "kind", "--cap-add", "NET_ADMIN",
       "python:3.12-alpine", "python3", "-u", "-c", open(f"{HERE}/sink.py").read())
    ip = sh("docker", "inspect", "-f", "{{.NetworkSettings.Networks.kind.IPAddress}}", "outside")
    # Clients from outside reach pod addresses directly, as with a load balancer that targets pod IPs.
    worker2 = nodes()["lab-worker2"]
    cidr = kubectl("get", "node", "lab-worker2", "-o", "jsonpath={.spec.podCIDR}")
    sh("docker", "exec", "outside", "ip", "route", "add", cidr, "via", worker2)
    return ip


def deploy(image, network):
    block = "".join(f"      {line}\n" for line in network)
    manifest = open(f"{HERE}/obi.yaml").read().replace("__IMAGE__", image).replace("__CACHE__", "cache.obi:50055" if CACHE else "").replace("__NETWORK__\n", block)
    kubectl("-n", "obi", "delete", "ds", "obi", "--ignore-not-found", "--wait=true", check=False)
    kubectl("-n", "obi", "wait", "--for=delete", "pod", "-l", "app=obi", "--timeout=120s", check=False)
    kubectl("apply", "-f", "-", data=manifest)
    kubectl("-n", "obi", "rollout", "status", "ds/obi", "--timeout=300s")
    time.sleep(30)
    restarts = kubectl("-n", "obi", "get", "pods", "-l", "app=obi", "-o",
                       "jsonpath={.items[*].status.containerStatuses[0].restartCount}")
    if set(restarts.split()) != {"0"}:
        print(kubectl("-n", "obi", "logs", "ds/obi", "--tail=40", check=False))
        sys.exit("agent restarted")


def scrape():
    series = []
    for node, ip in nodes().items():
        for line in sh("curl", "-s", "-m", "10", f"http://{ip}:9465/metrics").splitlines():
            m = re.match(r"(obi_network_\w+)\{(.*)\} ([0-9.e+]+)$", line)
            if m:
                labels = dict(re.findall(r'(\w+)="([^"]*)"', m.group(2)))
                series.append((node, m.group(1), labels, float(m.group(3))))
    return series


def settle():
    last, series = None, []
    time.sleep(12)
    for _ in range(12):
        series = scrape()
        total = sum(v for _, _, lb, v in series if lb.get("dst_port", "").startswith("900"))
        if total == last:
            break
        last = total
        time.sleep(8)
    return series


def total(series, metric, **match):
    return sum(v for _, name, lb, v in series
               if name == metric and all(lb.get(k) == v2 for k, v2 in match.items()))


FLOW = "obi_network_flow_bytes_total"
ZONE = "obi_network_inter_zone_bytes_total"


def zones():
    if CACHE:
        kubectl("apply", "-f", f"{HERE}/cache.yaml")
        kubectl("-n", "obi", "rollout", "status", "deploy/cache", "--timeout=300s")
    deploy(IMAGE, [])
    src = ("shop", pod("shop", "sender-cross")[0])
    dst_ip = pod("orders", "sink-cross")[1]

    def phase(title, port):
        before = counter(src, "tx_bytes")
        kubectl("-n", src[0], "exec", src[1], "--", "python3", "-c", SEND, dst_ip, str(port), str(SIZE))
        ref = counter(src, "tx_bytes") - before
        series = settle()
        match = {"dst_port": str(port), "k8s_src_owner_name": "sender-cross", "k8s_dst_owner_name": "sink-cross"}
        flow = total(series, FLOW, **match)
        zone = total(series, ZONE, **match)
        print(f"\n### {title}")
        print(f"pod eth0 tx bytes {ref}; flow bytes {flow:.0f} (ratio {flow / ref:.3f}); "
              f"inter-zone bytes {zone:.0f} (ratio {zone / ref:.3f})")
        for node, name, lb, v in series:
            if name == FLOW and all(lb.get(k) == x for k, x in match.items()):
                print(f"  agent {node}: src_zone={lb.get('src_zone')!r} dst_zone={lb.get('dst_zone')!r} "
                      f"src_node={lb.get('k8s_src_node_name')!r} dst_node={lb.get('k8s_dst_node_name')!r} {v:.0f}")

    hostnet = "jsonpath={range .items[?(@.spec.hostNetwork==true)]}{.spec.nodeName}{' '}{.metadata.name}{'\\n'}{end}"
    print("## hostNetwork pods at start\n" + kubectl("get", "pods", "-A", "-o", hostnet))
    phase("1. agents just started (kube-proxy, CNI and the agent itself are hostNetwork)", 9001)
    kubectl("apply", "-f", f"{HERE}/hostpods.yaml")
    kubectl("-n", "obi", "rollout", "status", "ds/hostpods", "--timeout=180s")
    time.sleep(10)
    phase("2. a hostNetwork DaemonSet appeared after the nodes", 9002)
    kubectl("label", "nodes", "--all", "lab/touch=1", "--overwrite")
    time.sleep(10)
    phase("3. the Node objects changed (a label was added), so the Node is the last writer", 9003)
    kubectl("-n", "obi", "rollout", "restart", "ds/hostpods")
    kubectl("-n", "obi", "rollout", "status", "ds/hostpods", "--timeout=180s")
    time.sleep(10)
    phase("4. the hostNetwork pods were restarted", 9004)
    if CACHE:
        kubectl("-n", "obi", "rollout", "restart", "deploy/cache")
        kubectl("-n", "obi", "rollout", "status", "deploy/cache", "--timeout=180s")
        time.sleep(30)
        phase("5. the metadata cache restarted and the agents reconnected", 9000)


TC = "source: tc"
CONFIGS = [
    ("default (socket_filter)", []),
    ("socket_filter direction=egress", ["direction: egress"]),
    ("socket_filter exclude_interfaces=[lo,eth0]", ["exclude_interfaces: [lo, eth0]"]),
    ("socket_filter deduper=none", ["deduper: none"]),
    ("tc both", [TC]),
    ("tc egress", [TC, "direction: egress"]),
    ("tc ingress", [TC, "direction: ingress"]),
    ("tc veth both", [TC, "interfaces: ['/^veth/']"]),
    ("tc veth ingress", [TC, "interfaces: ['/^veth/']", "direction: ingress"]),
    ("tc veth egress", [TC, "interfaces: ['/^veth/']", "direction: egress"]),
    ("tc eth0 both", [TC, "interfaces: [eth0]"]),
    ("tc eth0 egress", [TC, "interfaces: [eth0]", "direction: egress"]),
    ("tc eth0 ingress", [TC, "interfaces: [eth0]", "direction: ingress"]),
]


def dedup():
    outside = start_outside()
    senders = {k: ("shop", pod("shop", f"sender-{k}")[0]) for k in ("cross", "same", "ext")}
    sink_in = ("orders", pod("orders", "sink-in")[0])
    ips = {k: pod("orders", f"sink-{k}")[1] for k in ("cross", "same", "in")}
    ips["ext"] = outside
    rows = []
    rule_rows = []
    for title, network in [c for c in CONFIGS if not ONLY or c[0] in ONLY.split(";")]:
        deploy(IMAGE, network)
        ref, procs = {}, {}
        for k in ("cross", "same", "ext", "in"):
            where, name = (sink_in, "rx_bytes") if k == "in" else (senders[k], "tx_bytes")
            before = counter(where, name)
            if k == "in":
                sh("docker", "exec", "outside", "python3", "-c", SEND, ips[k], "9000", str(SIZE))
            else:
                kubectl("-n", where[0], "exec", where[1], "--", "python3", "-c", SEND, ips[k], "9000", str(SIZE))
            ref[k] = counter(where, name) - before
        series = settle()
        row = [title]
        print(f"\n### {title}")
        for k in ("cross", "same", "ext", "in"):
            got = total(series, FLOW, dst_address=ips[k], dst_port="9000")
            row.append(f"{got / ref[k]:.2f}")
            print(f"{k}: reference {ref[k]} metric {got:.0f}")
            for node, name, lb, v in series:
                if name == FLOW and lb.get("dst_address") == ips[k] and lb.get("dst_port") == "9000":
                    print(f"    agent {node}: src={lb.get('k8s_src_owner_name') or lb.get('src_address')!r} "
                          f"{v / ref[k]:.2f}")
            if k == "ext":
                own = total(series, FLOW, dst_address=ips[k], dst_port="9000", k8s_src_owner_name="sender-ext")
                row.append(f"{own / ref[k]:.2f}")
        rows.append(row)
        # Keep a series only if the source node reported it; a source without a node has one reporter.
        kept = [s for s in series if not s[2].get("k8s_src_node_ip") or s[2]["k8s_src_node_ip"] == s[2].get("obi_ip")]
        rule = [total(kept, FLOW, dst_address=ips[k], dst_port="9000") / ref[k] for k in ("cross", "same", "ext", "in")]
        own = total(kept, FLOW, dst_address=ips["ext"], dst_port="9000", k8s_src_owner_name="sender-ext") / ref["ext"]
        rule_rows.append([title] + [f"{v:.2f}" for v in rule[:3] + [own] + rule[3:]])
    print("\n## metric bytes / reference bytes")
    print("| config | pod->pod other node | pod->pod same node | pod->external, all series | "
          "pod->external, series with the pod as source | external->pod |")
    print("|---|---|---|---|---|---|")
    for row in rows:
        print("| " + " | ".join(row) + " |")
    print("\n## the same, keeping only series reported by the source node (obi.ip == k8s.src.node.ip)")
    for row in rule_rows:
        print("| " + " | ".join(row) + " |")


{"zones": zones, "dedup": dedup}[sys.argv[1]]()
