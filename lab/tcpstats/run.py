"""Slow lossy link between two network namespaces, a long connection over it, then a connection storm on loopback."""
import json, os, pathlib, re, socket, subprocess, sys, threading, time, urllib.request
V = os.environ["VARIANT"]; IMAGE = os.environ["IMAGE"]
F = {"min": ["stats_tcp_retransmits", "stats_tcp_failed_connections"]}
F["conn"] = F["min"] + ["stats_tcp_successful_connections"]
F["rtt"] = F["conn"] + ["stats_tcp_rtt"]
F["io"] = F["rtt"] + ["stats_tcp_io"]
F["dns"] = ["application_red"]
F["filter"] = F["min"]
def sh(c, check=True, **k):
    r = subprocess.run(c, shell=True, text=True, capture_output=True, **k)
    if check and r.returncode: print("FAILED", c, r.stdout[-500:], r.stderr[-800:]); sys.exit(1)
    return r.stdout
def ns(n, c, **k): return sh(f"ip netns exec {n} {c}", **k)
def link():
    sh("ip netns add a; ip netns add b; ip link add va netns a type veth peer name vb netns b")
    for n, i, ip in (("a", "va", "10.201.0.2"), ("b", "vb", "10.202.0.2")):
        ns(n, f"ip addr add {ip}/8 dev {i}"); ns(n, f"ip link set {i} up"); ns(n, "ip link set lo up")
        ns(n, f"ethtool -K {i} tso off gso off gro off", check=False)
    ns("a", "tc qdisc add dev va root netem delay 80ms loss 2% limit 100000")
    ns("b", "tc qdisc add dev vb root netem delay 80ms limit 100000")
def agent():
    d = pathlib.Path("/tmp/obi"); d.mkdir(exist_ok=True); r = pathlib.Path("/tmp/rules"); r.mkdir(exist_ok=True)
    (r / "rules.yaml").write_text("default: {ratio: 0, errors: false}\nlimits: {spans_per_second: 200, burst: 400}\n")
    sel = "".join(f"    {m}: {{include: [src.cidr, dst.cidr{x}]}}\n" for m, x in (("obi.stat.tcp.rtt", ""), ("obi.stat.tcp.failed.connections", ", reason"), ("obi.stat.tcp.successful.connections", ""), ("obi.stat.tcp.retransmits", ""), ("obi.stat.tcp.io", ", network.io.direction")))
    cfg = f"""log_level: info
javaagent: {{enabled: false}}
internal_metrics: {{bpf_metric_scrape_interval: 0s}}
metrics: {{features: [{', '.join(F[V])}]}}
prometheus_export: {{port: 9465, path: /metrics, instrumentations: [{'dns' if V == 'dns' else 'kafka'}]}}
stats:
  cidrs:
    - {{cidr: 10.201.0.0/16, name: region-a}}
    - {{cidr: 10.202.0.0/16, name: region-b}}
    - {{cidr: 0.0.0.0/0, name: other}}
attributes:
  select:
{sel}"""
    if V == "dns":
        cfg += "    dns.lookup.duration: {include: [error.type, dns.question.name]}\ndiscovery:\n  poll_interval: 2s\n  instrument:\n    - exe_path: '*python*'\n"
    if V == "filter":
        cfg += "filter:\n  stats:\n    dst.cidr:\n      match: '{region-b,region-c}*'\n"
    (d / "c.yml").write_text(cfg)
    sh(f"docker run -d --name obi --privileged --pid=host --network=host -m 512m -e GOMEMLIMIT=358MiB -e OTEL_EBPF_KUBE_METADATA_ENABLE=false -v {d}:/config:ro -v {r}:/etc/obi-agent:ro -v /sys/kernel/tracing:/sys/kernel/tracing {IMAGE} --config=/config/c.yml")
    for i in range(60):
        try: metrics(); break
        except OSError: time.sleep(1)
    else: print(sh("docker logs obi 2>&1 | tail -40")); sys.exit(1)
    time.sleep(8)
def metrics():
    t = urllib.request.urlopen("http://127.0.0.1:9465/metrics", timeout=5).read().decode()
    return [l for l in t.splitlines() if re.match(r"obi_stat_|dns_lookup", l)]
def show(tag):
    try: L = [l for l in metrics() if "_bucket" not in l]
    except OSError as e: L = [repr(e)]
    print(f"--- {tag}"); [print("  ", l[:230]) for l in L] or print("   no series")
def usage():
    c = sh("docker inspect -f '{{.Id}}' obi").strip()
    u = next(pathlib.Path("/sys/fs/cgroup").glob(f"**/*{c}*/cpu.stat")).read_text()
    m = next(pathlib.Path("/sys/fs/cgroup").glob(f"**/*{c}*/memory.current")).read_text()
    p = json.loads(sh("bpftool prog show -j", check=False) or "[]")
    return time.time(), int(re.search(r"usage_usec (\d+)", u)[1]), int(m), {x["id"]: (x.get("name"), x.get("run_time_ns", 0), x.get("run_cnt", 0)) for x in p}
def cost(tag, before, events):
    t0, u0, _, p0 = before; t1, u1, m, p1 = usage(); dt = t1 - t0; tot = 0
    print(f"--- cost {tag}: {dt:.0f}s, agent cpu {(u1-u0)/dt/1000:.1f} mCPU, memory {m/2**20:.0f} MiB, events/s {events/dt:.0f}, user cpu per event {(u1-u0)/max(events,1):.1f} us")
    for i, (n, t, c) in sorted(p1.items(), key=lambda x: -(x[1][1] - p0.get(x[0], (0, 0, 0))[1])):
        a = p0.get(i, (0, 0, 0)); dt_ns, dc = t - a[1], c - a[2]; tot += dt_ns
        if dc > 50 and str(n).startswith("obi_"): print(f"   bpf {n}: {dc/dt:.0f}/s, {dt_ns/dc:.0f} ns each, {dt_ns/dt/1e6:.2f} mCPU")
SINK = "import socket,threading\ns=socket.create_server(('0.0.0.0',9092),backlog=4096)\ndef h(c):\n  while c.recv(1<<20): pass\n  c.close()\nwhile True:\n  c,_=s.accept(); threading.Thread(target=h,args=(c,),daemon=True).start()"
SEND = "import socket,time\nc=socket.create_connection(('10.202.0.2',9092))\ne=time.time()+60\nn=0\nwhile time.time()<e:\n  c.sendall(b'x'*200000); n+=200000; time.sleep(0.1)\nprint('sent',n); c.close()"
def bg(cmd): return subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
def retr(): return int(re.search(r"TcpRetransSegs\s+(\d+)", ns("a", "nstat -az TcpRetransSegs"))[1])
def slow_link():
    sink = bg(["ip", "netns", "exec", "b", "python3", "-c", SINK]); time.sleep(1); r0 = retr()
    snd = bg(["ip", "netns", "exec", "a", "python3", "-c", SEND])
    for i in range(3):
        time.sleep(18); show(f"long connection open, {18*(i+1)} s; kernel TcpRetransSegs {retr()-r0}")
        o = ns("a", "ss -tin dst 10.202.0.2"); print("   ss:", " ".join(re.findall(r"(?:rtt|cwnd|retrans|delivery_rate|bytes_retrans):?\s?\S+", o))[:200])
    print(snd.communicate()[0].strip()); time.sleep(3); show(f"long connection closed; kernel TcpRetransSegs {retr()-r0}")
    refused = "import socket\nfor i in range(100):\n  s=socket.socket()\n  try: s.connect(('10.202.0.2',9999))\n  except OSError: pass\n  s.close()"
    lost = "import socket\nfor i in range(5):\n  s=socket.socket(); s.settimeout(3)\n  try: s.connect(('10.202.0.99',9092))\n  except OSError as e: pass\n  s.close()"
    ns("a", "ip neigh add 10.202.0.99 lladdr 02:00:00:00:00:99 dev va"); ns("a", "tc qdisc change dev va root netem delay 10ms loss 0%"); ns("b", "tc qdisc change dev vb root netem delay 10ms")
    subprocess.run(["ip", "netns", "exec", "a", "python3", "-c", refused]); subprocess.run(["ip", "netns", "exec", "a", "python3", "-c", lost])
    time.sleep(3); show("after 100 refused connects and 5 connects without an answer"); sink.kill()
def storm():
    srv = bg(["python3", "-c", "import socket\ns=socket.create_server(('127.0.0.1',7000),backlog=4096)\nwhile True:\n  c,_=s.accept(); c.recv(10); c.sendall(b'ok'); c.close()"]); time.sleep(1)
    b = usage(); n = 0; e = time.time() + 30
    while time.time() < e:
        t = time.time()
        for _ in range(50):
            c = socket.create_connection(("127.0.0.1", 7000)); c.sendall(b"hi"); c.recv(10); c.recv(1); c.close(); n += 1
        time.sleep(max(0, 0.1 - (time.time() - t)))
    cost("500 connections/s", b, n); srv.kill()
def bulk():
    srv = bg(["python3", "-c", SINK.replace("0.0.0.0", "127.0.0.1")]); time.sleep(1); c = socket.create_connection(("127.0.0.1", 9092))
    b = usage(); n = 0; e = time.time() + 20; d = b"x" * 16384
    while time.time() < e: c.sendall(d); n += 1
    dt = time.time() - b[0]; cost(f"one busy connection, {n*16384/dt/2**20:.0f} MiB/s in 16 KiB sends", b, n); c.close(); srv.kill()
def dns():
    pathlib.Path("/tmp/dq.py").write_text("""import socket,struct,sys,time
def q(name,i): return struct.pack('>HHHHHH',i,0x100,1,0,0,0)+b''.join(bytes([len(p)])+p.encode() for p in name.split('.'))+b'\\0'+struct.pack('>HH',1,1)
time.sleep(12); ok=lost=nx=0
for i in range(6000):
  s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.connect(('10.202.0.2',53)); s.settimeout(0.3)
  s.send(q('missing.example.com' if i%10==0 else 'broker.example.com',i%65000+1))
  try:
    r=s.recv(512); ok+=(r[3]&15)==0; nx+=(r[3]&15)==3
  except OSError: lost+=1
  s.close(); time.sleep(0.002)
print('client: ok',ok,'nxdomain',nx,'no answer',lost)""")
    ns("a", "tc qdisc change dev va root netem delay 1ms loss 1%"); ns("b", "tc qdisc change dev vb root netem delay 1ms")
    d = bg("ip netns exec b dnsmasq -d -p 53 --no-resolv --no-hosts --local=/example.com/ --address=/broker.example.com/10.0.0.1".split())
    c = bg(["ip", "netns", "exec", "a", "python3", "/tmp/dq.py"]); time.sleep(11); b = usage()
    print(c.communicate()[0].strip()); cost("DNS queries", b, 6000); time.sleep(8); show("dns metric"); d.kill()
def filtered():
    """Failed connects to region-b must stay, failed connects to loopback ("other") must go."""
    ns("a", "tc qdisc change dev va root netem delay 10ms loss 0%"); ns("b", "tc qdisc change dev vb root netem delay 10ms")
    c = "import socket\nfor i in range(50):\n  s=socket.socket()\n  try: s.connect(('%s',9999))\n  except OSError: pass\n  s.close()"
    ns("a", f'python3 -c "{c % "10.202.0.2"}"'); sh(f'python3 -c "{c % "127.0.0.1"}"'); time.sleep(3); show("50 refused connects to region-b, 50 to loopback")
    L = [l for l in metrics() if "failed" in l]
    ok = len(L) == 1 and 'dst_cidr="region-b"' in L[0] and L[0].endswith(" 50")
    print("FILTER", "PASS" if ok else "FAIL"); sys.exit(not ok)
link(); agent()
if V == "dns": dns()
elif V == "filter": filtered()
else: slow_link(); storm(); bulk()
print(sh("docker logs obi 2>&1 | grep -i -E 'level=(warn|error)' | head -8", check=False))
