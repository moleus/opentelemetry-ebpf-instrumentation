"""Lab: which OBI network flows a pod appears in when one end is a node, against its interface counters."""
import json
import os
import re
import subprocess
import sys
import time

IMAGE = os.environ["IMAGE"]
HERE = os.path.dirname(os.path.abspath(__file__))
UP, DOWN = 30 * 1024 * 1024, 10 * 1024 * 1024
FLOW = "obi_network_flow_bytes_total"


def sh(*cmd, data=None, check=True):
    r = subprocess.run(cmd, input=data, capture_output=True, text=True)
    if check and r.returncode != 0:
        sys.exit(f"{' '.join(cmd)}\n{r.stdout}\n{r.stderr}")
    return r.stdout.strip()


def kubectl(*args, **kw):
    return sh("kubectl", *args, **kw)


def pod(app):
    p = json.loads(kubectl("-n", "lab", "get", "pod", "-l", f"app={app}", "-o", "json"))["items"][0]
    return {"app": app, "name": p["metadata"]["name"], "ip": p["status"]["podIP"]}


def nodes():
    items = json.loads(kubectl("get", "nodes", "-o", "json"))["items"]
    return {n["metadata"]["name"]: (
        [a["address"] for a in n["status"]["addresses"] if a["type"] == "InternalIP"][0], n["spec"]["podCIDR"])
        for n in items}


def counters(p):
    out = kubectl("-n", "lab", "exec", p["name"], "--", "cat",
                  "/sys/class/net/eth0/statistics/tx_bytes", "/sys/class/net/eth0/statistics/rx_bytes")
    return [int(x) for x in out.split()]


def scrape():
    series = {}
    for node, (ip, _) in nodes().items():
        for line in sh("curl", "-s", "-m", "10", f"http://{ip}:9465/metrics").splitlines():
            m = re.match(rf"{FLOW}\{{(.*)\}} ([0-9.e+]+)$", line)
            if m:
                series[(node, m.group(1))] = float(m.group(2))
    return series


def delta(before):
    rows = []
    for (node, labels), v in scrape().items():
        d = v - before.get((node, labels), 0)
        if d > 0:
            rows.append((node, dict(re.findall(r'(\w+)="([^"]*)"', labels)), d))
    return rows


def settle(before, ips):
    last, rows = None, []
    time.sleep(12)
    for _ in range(10):
        rows = delta(before)
        total = sum(v for _, lb, v in rows if lb.get("src_address") in ips or lb.get("dst_address") in ips)
        if total == last:
            break
        last = total
        time.sleep(7)
    return rows


# aggregator rules: which of the reports of the agents to keep
def raw(lb):
    return True


def source_node(lb):
    return not lb.get("k8s_src_node_ip") or lb["k8s_src_node_ip"] == lb["obi_ip"]


def with_destination(lb):
    if lb.get("k8s_src_node_ip"):
        return lb["k8s_src_node_ip"] == lb["obi_ip"]
    return not lb.get("k8s_dst_node_ip") or lb["k8s_dst_node_ip"] == lb["obi_ip"]


def with_destination_and_nodes(lb):
    if not with_destination(lb):
        return False
    if lb.get("k8s_src_owner_type") == "Node" and lb.get("k8s_dst_owner_type") == "Node":
        return lb["src_address"] == lb["obi_ip"]
    return True


def without_services(lb):
    return with_destination_and_nodes(lb) and "Service" not in (lb.get("k8s_src_owner_type"), lb.get("k8s_dst_owner_type"))


RULES = [("no rule", raw), ("source node (current)", source_node), ("+ destination node", with_destination),
         ("+ node-to-node by address", with_destination_and_nodes),
         ("+ no Service rows", without_services)]


def side(lb, s):
    return f"{lb.get(f'k8s_{s}_owner_type') or '-'}/{lb.get(f'k8s_{s}_owner_name') or '-'}"


def show(title, rows, subject, ips):
    agents = {ip: n for n, (ip, _) in nodes().items()}
    merged = {}
    for node, lb, v in rows:
        relevant = lb.get("src_address") in ips or lb.get("dst_address") in ips
        # one line per flow and reporting agent; ephemeral ports are summed away
        ports = [lb.get("src_port", ""), lb.get("dst_port", "")]
        ports = ["*" if int(p or 0) >= 32768 else p for p in ports]
        key = (relevant, lb.get("src_address"), ports[0], side(lb, "src"), lb.get("dst_address"), ports[1],
               side(lb, "dst"), node, lb.get("obi_ip"), lb.get("k8s_src_node_ip", ""), lb.get("k8s_dst_node_ip", ""))
        merged[key] = merged.get(key, 0) + v
    for key, v in sorted(merged.items(), key=lambda kv: (not kv[0][0], -kv[1])):
        relevant, sa, sp, so, da, dp, do, node, obi, sn, dn = key
        if v < (20_000 if relevant else 1_000_000):
            continue
        keep = "K" if source_node({"k8s_src_node_ip": sn, "obi_ip": obi}) else " "
        print(f"  {'  ' if relevant else '~ '}{keep} {sa}:{sp} {so} -> {da}:{dp} {do} | agent {node} obi.ip={obi} "
              f"src.node.ip={sn or '-'} dst.node.ip={dn or '-'} | {v:.0f}")


def follow_nat(manifest):
    """The same agent config in format v2, the only one that has deduplication.follow_nat."""
    head, rest = manifest.split("  obi-config.yml: |\n")
    config, tail = rest.split("\n---\n", 1)
    with open("/tmp/v1.yml", "w") as f:
        f.write("\n".join(line[4:] for line in config.splitlines()) + "\n")
    # the agent image has no `config migrate`; the upstream binary has
    r = subprocess.run(["docker", "run", "--rm", "-v", "/tmp/v1.yml:/c.yml", "otel/ebpf-instrument:main", "config", "migrate", "--allow-partial", "/c.yml"],
                       capture_output=True, text=True)
    print(r.stderr)
    # a partial migration drops only application metric settings, and exits non-zero
    if r.stdout.count("follow_nat: false") != 1:
        sys.exit(f"migrate failed: {r.returncode}\n{r.stdout}")
    v2 = r.stdout.replace("follow_nat: false", "follow_nat: true")
    print(v2)
    block = "".join(f"    {line}\n" for line in v2.splitlines())
    return f"{head}  obi-config.yml: |\n{block}---\n{tail}"


def main():
    all_nodes = nodes()
    node_ip = {n: v[0] for n, v in all_nodes.items()}
    worker, worker2, cp = node_ip["lab-worker"], node_ip["lab-worker2"], node_ip["lab-control-plane"]

    sh("docker", "run", "-d", "--name", "outside", "--network", "kind", "--cap-add", "NET_ADMIN",
       "-v", f"{HERE}:/lab:ro", "python:3.12-alpine", "python3", "-u", "/lab/server.py", "9000")
    outside = sh("docker", "inspect", "-f", "{{.NetworkSettings.Networks.kind.IPAddress}}", "outside")
    for ip, cidr in all_nodes.values():
        sh("docker", "exec", "outside", "ip", "route", "add", cidr, "via", ip)

    manifest = open(f"{HERE}/obi.yaml").read().replace("__IMAGE__", IMAGE).replace("__NETWORK__\n", "")
    if os.environ.get("FOLLOW_NAT") == "1":
        manifest = follow_nat(manifest)
    kubectl("apply", "-f", "-", data=manifest)
    kubectl("-n", "obi", "rollout", "status", "ds/obi", "--timeout=300s")
    time.sleep(30)

    cli, srv, hna, hnb = pod("cli"), pod("srv"), pod("hn-a"), pod("hn-b")
    for p in (cli, hna, hnb):
        kubectl("-n", "lab", "exec", "-i", p["name"], "--", "sh", "-c", "cat > /tmp/client.py",
                data=open(f"{HERE}/client.py").read())
    kubectl("-n", "lab", "exec", "-i", cli["name"], "--", "sh", "-c", "cat > /tmp/poll.py",
            data=open(f"{HERE}/poll.py").read())
    cluster_ip = kubectl("-n", "lab", "get", "svc", "srv", "-o", "jsonpath={.spec.clusterIP}")
    hn_cluster_ip = kubectl("-n", "lab", "get", "svc", "hn-b", "-o", "jsonpath={.spec.clusterIP}")
    print(f"nodes {node_ip}\npods cli={cli['ip']} srv={srv['ip']} outside={outside} clusterIP={cluster_ip}/{hn_cluster_ip}")

    def client(where, host, port):
        if where == "outside":
            sh("docker", "exec", "outside", "python3", "/lab/client.py", host, str(port), str(UP), str(DOWN))
        else:
            kubectl("-n", "lab", "exec", where["name"], "--", "python3", "/tmp/client.py",
                    host, str(port), str(UP), str(DOWN))

    def poll():
        kubectl("-n", "lab", "exec", cli["name"], "--", "python3", "/tmp/poll.py", cp, worker, worker2)

    scenarios = [
        ("pod -> hostNetwork pod, same node", cli, lambda: client(cli, worker, 19000)),
        ("pod -> hostNetwork pod, other node", cli, lambda: client(cli, worker2, 19000)),
        ("hostNetwork pod -> pod, same node", srv, lambda: client(hnb, srv["ip"], 9000)),
        ("hostNetwork pod -> pod, other node", srv, lambda: client(hna, srv["ip"], 9000)),
        ("pod -> kubelet on all nodes", cli, poll),
        ("external -> pod IP", srv, lambda: client("outside", srv["ip"], 9000)),
        ("external -> NodePort of another node", srv, lambda: client("outside", cp, 30001)),
        ("external -> NodePort of the pod's node", srv, lambda: client("outside", worker2, 30001)),
        ("external -> NodePort, externalTrafficPolicy Local", srv, lambda: client("outside", worker2, 30002)),
        ("external -> hostPort", srv, lambda: client("outside", worker2, 9100)),
        ("pod -> NodePort of another node", cli, lambda: client(cli, cp, 30001)),
        ("pod -> ClusterIP -> pod on another node", cli, lambda: client(cli, cluster_ip, 80)),
        ("pod -> ClusterIP -> hostNetwork pod on another node", cli, lambda: client(cli, hn_cluster_ip, 80)),
        ("pod -> external (SNAT)", cli, lambda: client(cli, outside, 9000)),
    ]
    table = []
    for title, subject, action in scenarios:
        before = scrape()
        tx0, rx0 = counters(subject)
        action()
        tx1, rx1 = counters(subject)
        tx, rx = tx1 - tx0, rx1 - rx0
        ips = {subject["ip"]}
        rows = settle(before, ips)
        print(f"\n### {title}: {subject['app']} eth0 tx {tx} rx {rx}")
        show(title, rows, subject, ips)
        for name, rule in RULES:
            out = sum(v for _, lb, v in rows if rule(lb) and lb.get("src_address") in ips)
            inn = sum(v for _, lb, v in rows if rule(lb) and lb.get("dst_address") in ips)
            to_node = sum(v for _, lb, v in rows if rule(lb) and lb.get("src_address") in ips
                          and lb.get("k8s_dst_owner_type") == "Node")
            from_node = sum(v for _, lb, v in rows if rule(lb) and lb.get("dst_address") in ips
                            and lb.get("k8s_src_owner_type") == "Node")
            table.append((title, name, out / tx, inn / rx, to_node / tx, from_node / rx))
            print(f"  RATIO [{name}] out {out / tx:.2f} in {inn / rx:.2f} (to Node {to_node / tx:.2f}, from Node {from_node / rx:.2f})")
    print("\n## metric bytes / pod eth0 bytes (out, in)")
    print("| scenario | " + " | ".join(n for n, _ in RULES) + " |")
    for title, _, _ in scenarios:
        cells = [f"{o:.2f} / {i:.2f}" for t, _, o, i, _, _ in table if t == title]
        print("| " + title + " | " + " | ".join(cells) + " |")


main()
