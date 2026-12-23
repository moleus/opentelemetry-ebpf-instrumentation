#!/usr/bin/env python3
"""Measures the memory of obi-agent while Go executables appear on its node.

Argument: the variant name (see VARIANTS). Prints one "RESULT {json}" line per measurement.
"""
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request

NODE = "lab-worker"
MB = 1024 * 1024
IMAGE = os.environ["IMAGE"]
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = "/tmp/lab"

BASE = {"GOGC": "50", "GOMEMLIMIT": "358MiB", "PCLNTAB": "35MiB", "EXCLUDE": ""}
NOLIMIT = {"PCLNTAB": "1000MiB"}
VARIANTS = {
    "base": {},
    "nolimit": NOLIMIT,
    "nolimit-memlimit200": dict(NOLIMIT, GOMEMLIMIT="200MiB"),
    "nolimit-gogc25": dict(NOLIMIT, GOGC="25"),
    "pclntab20": {"PCLNTAB": "20MiB"},
    "exclude": {"EXCLUDE": "        - exe_path: '*temporal-server*'"},
}

# name: (namespace, deployment, executable basename)
APPS = {
    "echo": ("apps", "echo", "http-echo"),
    "caddy-stripped": ("apps", "caddy-stripped", "caddy-stripped"),
    "caddy-debug": ("apps", "caddy-debug", "caddy-debug"),
    "argocd": ("apps", "argocd", "argocd"),
    "keda-metrics": ("keda", "keda-metrics-apiserver", "keda-adapter"),
    "keda-webhooks": ("keda", "keda-admission", "keda-admission-webhooks"),
    "keda-operator": ("keda", "keda-operator", "keda"),
    "kyverno": ("kyverno", "kyverno-admission-controller", "kyverno"),
    "temporal": ("apps", "temporal", "temporal-server"),
    "alloy": ("apps", "alloy", "alloy"),
    "thanos": ("apps", "thanos", "thanos"),
    "prometheus": ("apps", "prometheus", "prometheus"),
}


def sh(cmd, check=True, timeout=600):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f"{cmd}\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}")
    return r.stdout


def node(cmd, check=False):
    return sh(f"docker exec {NODE} sh -c '{cmd}'", check=check)


def wait_for(what, cond, timeout=180, every=1.0):
    end = time.time() + timeout
    while time.time() < end:
        v = cond()
        if v:
            return v
        time.sleep(every)
    print(f"TIMEOUT waiting for {what}", flush=True)
    return None


def pids_of(exe):
    out = node('for p in /proc/[0-9]*; do e=$(readlink $p/exe 2>/dev/null) && echo "${p#/proc/} $e"; done')
    return [int(l.split()[0]) for l in out.splitlines() if l.split(None, 1)[1].split("/")[-1] == exe]


def scale(app, n):
    ns, dep, exe = APPS[app]
    sh(f"kubectl -n {ns} scale deploy/{dep} --replicas={n}")
    if n:
        wait_for(f"{app} process", lambda: pids_of(exe), timeout=400)
    else:
        wait_for(f"{app} exit", lambda: not pids_of(exe), timeout=120)


SAMPLER = r"""
old="$1"
while :; do
  p=$(pgrep -x obi | head -1)
  [ -n "$p" ] && [ "$p" != "$old" ] && break
  sleep 0.05
done
cg=/sys/fs/cgroup$(awk -F: '$1==0{print $3}' /proc/$p/cgroup)
echo "CGROUP $cg"
while [ -r $cg/memory.current ]; do
  echo "$(date +%s.%N) current=$(cat $cg/memory.current 2>/dev/null) peak=$(cat $cg/memory.peak 2>/dev/null) $(awk '/^(anon|file|kernel|slab|percpu|sock|vmalloc|inactive_file) /{printf "%s=%s ",$1,$2}' $cg/memory.stat 2>/dev/null)"
  sleep 0.1
done
"""


class Sampler:
    def __init__(self):
        self.samples = []
        old = node("pgrep -x obi | head -1").strip()
        self.p = subprocess.Popen(["docker", "exec", "-i", NODE, "bash", "-s", "--", old or "0"],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.p.stdin.write(SAMPLER)
        self.p.stdin.close()
        self.t = threading.Thread(target=self._read, daemon=True)
        self.t.start()

    def _read(self):
        for line in self.p.stdout:
            if line.startswith("CGROUP"):
                continue
            parts = line.split()
            try:
                s = {k: int(v) for k, v in (x.split("=") for x in parts[1:])}
                s["t"] = float(parts[0])
                self.samples.append(s)
            except ValueError:
                pass

    def window(self, t0=0):
        return [s for s in self.samples if s["t"] >= t0]

    def stable(self, seconds=12, tolerance=8 * MB):
        w = self.window(time.time() - seconds)
        if len(w) < 10 or self.samples[0]["t"] > time.time() - seconds:
            return False
        a = [s["anon"] for s in w]
        return max(a) - min(a) <= tolerance

    def stop(self):
        self.p.kill()


class Profiles:
    """Polls the heap profile of the agent and keeps every snapshot."""

    def __init__(self, ip, tag):
        self.url = f"http://{ip}:9466/debug/pprof/heap"
        self.dir = f"{OUT}/prof/{tag}"
        os.makedirs(self.dir, exist_ok=True)
        self.n = 0
        self.last = None
        self.stopped = False
        self.t = threading.Thread(target=self._run, daemon=True)
        self.t.start()

    def get(self):
        try:
            return urllib.request.urlopen(self.url, timeout=3).read()
        except OSError:
            return None

    def save(self, name, data):
        path = f"{self.dir}/{name}.pb.gz"
        with open(path, "wb") as f:
            f.write(data)
        return path

    def _run(self):
        prev = None
        while not self.stopped:
            data = self.get()
            if data and data != prev:
                prev = data
                self.n += 1
                self.save(f"{self.n:04d}", data)
            time.sleep(0.25)

    def stop(self):
        self.stopped = True
        self.t.join()


def pprof_top(path, index, base=None, lines=22):
    b = f"-base {base}" if base else ""
    return sh(f"go tool pprof -top -nodecount={lines} -sample_index={index} {b} {path} 2>/dev/null", check=False)


def pprof_total(path):
    m = re.search(r"of ([0-9.]+)([kMG]?B) total", pprof_top(path, "inuse_space", lines=1))
    if not m:
        return 0.0
    return float(m.group(1)) * {"B": 1 / MB, "kB": 1 / 1024, "MB": 1, "GB": 1024}[m.group(2)]


def biggest_inuse(prof):
    files = sorted(f"{prof.dir}/{f}" for f in os.listdir(prof.dir) if f[0].isdigit())
    if not files:
        return None, 0
    best = max(files, key=pprof_total)
    return best, round(pprof_total(best))


def node_ip():
    return sh(f"kubectl get node {NODE} -o jsonpath='{{.status.addresses[?(@.type==\"InternalIP\")].address}}'").strip()


def agent_logs():
    return sh("kubectl -n obi logs ds/obi --tail=-1", check=False)


def render(variant):
    y = open(f"{HERE}/obi.yaml").read()
    cfg = dict(BASE, **VARIANTS[variant])
    for k, v in cfg.items():
        y = y.replace(f"__{k}__", v)
    y = y.replace("__IMAGE__", IMAGE).replace("__RATIO__", "0").replace(
        "__FEATURES__", "application_red, application_service_graph, application_span_otel")
    path = f"{OUT}/obi.yaml"
    open(path, "w").write(y)
    return path


def stop_agent():
    sh("kubectl -n obi delete ds obi --ignore-not-found --wait=true", check=False)
    wait_for("agent exit", lambda: not node("pgrep -x obi").strip(), timeout=90)


def seen(exe, logs):
    """How the agent handled the executable, from its log."""
    out = []
    for line in logs.splitlines():
        if not re.search(rf'(cmd|exe)="?[^ "]*/{re.escape(exe)}(["\s]|$)', line):
            continue
        if "instrumenting process" in line:
            m = re.search(r"type=(\S+)", line)
            out.append("instrumented:" + (m.group(1) if m else "?"))
        elif "Skipping Go offset inspection" in line:
            m = re.search(r"pclntab_size=(\d+)", line)
            out.append("skipped:pclntab=" + (m.group(1) if m else "?"))
        else:
            out.append("other")
    return sorted(set(out))


def gc_peak(logs):
    """Largest heap size (MB) that gctrace reported: at GC start, at GC end, live."""
    t = [tuple(map(int, m)) for m in re.findall(r"(\d+)->(\d+)->(\d+) MB", logs)]
    return {"heap_start": max((x[0] for x in t), default=0), "heap_end": max((x[1] for x in t), default=0),
            "live": max((x[2] for x in t), default=0), "gcs": len(t)}


def peaks(samples):
    def mx(k):
        return round(max((s.get(k, 0) for s in samples), default=0) / MB, 1)
    ws = max((s["current"] - s.get("inactive_file", 0) for s in samples), default=0)
    last = samples[-1] if samples else {}
    return {"anon_peak": mx("anon"), "file_peak": mx("file"), "kernel_peak": mx("kernel"), "percpu_peak": mx("percpu"),
            "current_peak": mx("current"), "working_set_peak": round(ws / MB, 1),
            "slab_peak": mx("slab"), "vmalloc_peak": mx("vmalloc"), "kernel_end": round(last.get("kernel", 0) / MB, 1),
            "vmalloc_end": round(last.get("vmalloc", 0) / MB, 1),
            "anon_end": round(last.get("anon", 0) / MB, 1), "current_end": round(last.get("current", 0) / MB, 1),
            "samples": len(samples)}


def result(**kw):
    print("RESULT " + json.dumps(kw), flush=True)


def fresh(variant, apps, tag, ip, base_profile=None, show=False):
    """Starts the agent with the given applications already running."""
    stop_agent()
    sampler = Sampler()
    manifest = render(variant)
    prof = Profiles(ip, tag)
    t0 = time.time()
    sh(f"kubectl apply -f {manifest}")
    wait_for("agent", lambda: sampler.samples, timeout=200, every=0.5)
    expected = [a for a in apps if not (variant == "exclude" and APPS[a][2] == "temporal-server")]
    wait_for(f"apps handled {expected}",
             lambda: (lambda logs: all(seen(APPS[a][2], logs) for a in expected))(agent_logs()), timeout=90, every=2)
    wait_for("stable memory", lambda: time.time() - t0 > 30 and sampler.stable(), timeout=90)
    end = prof.get()
    prof.stop()
    sampler.stop()
    logs = agent_logs()
    open(f"{OUT}/log-{tag}.txt", "w").write(logs)
    restarts = sh("kubectl -n obi get pods -o jsonpath='{.items[*].status.containerStatuses[*].restartCount}'", check=False)
    p = peaks(sampler.samples)
    p["cgroup_peak"] = round(max((s.get("peak", 0) for s in sampler.samples), default=0) / MB, 1)
    best, inuse = biggest_inuse(prof)
    path = prof.save("end", end) if end else None
    result(kind="fresh", variant=variant, tag=tag, apps=apps, **p, gc=gc_peak(logs), inuse_snapshot_mb=inuse,
           restarts=restarts, handled={a: seen(APPS[a][2], logs) for a in apps})
    if show and path:
        print(f"### {tag}: allocated (alloc_space) minus empty node")
        print(pprof_top(path, "alloc_space", base_profile, lines=30))
        if best:
            print(f"### {tag}: largest live heap snapshot ({inuse} MB)")
            print(pprof_top(best, "inuse_space"))
    sys.stdout.flush()
    return path


def incremental(variant, ip):
    """Keeps one agent running and adds applications one at a time."""
    stop_agent()
    sampler = Sampler()
    sh(f"kubectl apply -f {render(variant)}")
    sh("kubectl -n obi rollout status ds/obi --timeout=200s")
    wait_for("stable memory", sampler.stable, timeout=90)
    prof = Profiles(ip, f"inc-{variant}")
    result(kind="empty", variant=variant, **peaks(sampler.window(time.time() - 10)))
    for app in APPS:
        before = prof.get()
        t0 = time.time()
        scale(app, 1)
        wait_for(f"{app} handled", lambda: seen(APPS[app][2], agent_logs()), timeout=60, every=2)
        t1 = time.time()
        wait_for("stable memory", lambda: time.time() - t1 > 15 and sampler.stable(), timeout=90)
        after = prof.get()
        w = sampler.window(t0)
        start = round(sampler.window(t0 - 3)[0]["anon"] / MB, 1)
        result(kind="incremental", variant=variant, app=app, anon_before=start, **peaks(w),
               handled=seen(APPS[app][2], agent_logs()))
        if before and after:
            print(f"### incremental {app}: allocated while it was added")
            print(pprof_top(prof.save(f"{app}-after", after), "alloc_space", prof.save(f"{app}-before", before), lines=18))
        scale(app, 0)
        t2 = time.time()
        wait_for("stable memory", lambda: time.time() - t2 > 12 and sampler.stable(), timeout=60)
    prof.stop()
    sampler.stop()


def binaries():
    os.makedirs(f"{OUT}/bin", exist_ok=True)
    for app, (_, _, exe) in APPS.items():
        scale(app, 1)
        pids = pids_of(exe)
        if not pids:
            result(kind="binary", app=app, error="no process")
            continue
        path = f"{OUT}/bin/{app}"
        sh(f"docker exec {NODE} cat /proc/{pids[0]}/exe > {path}")
        sections = {}
        for m in re.finditer(r"\]\s+(\S+)\s+\S+\s+[0-9a-f]+\s+[0-9a-f]+\s+([0-9a-f]+)", sh(f"readelf -SW {path}")):
            sections[m.group(1)] = int(m.group(2), 16)

        def size(*names):
            return round(sum(v for k, v in sections.items() if k.startswith(names)) / MB, 1)
        result(kind="binary", app=app, exe=exe, file_mb=round(os.path.getsize(path) / MB, 1),
               pclntab_bytes=sum(v for k, v in sections.items() if k.endswith("gopclntab")),
               pclntab_mb=round(sum(v for k, v in sections.items() if k.endswith("gopclntab")) / MB, 1),
               pclntab_section=[k for k in sections if k.endswith("gopclntab")],
               dwarf_mb=size(".debug_", ".zdebug_"), symtab_mb=size(".symtab", ".strtab"),
               go=sh(f"go version {path}", check=False).split(":")[-1].strip())
        os.remove(path)
        scale(app, 0)


def main():
    variant = sys.argv[1]
    os.makedirs(OUT, exist_ok=True)
    ip = node_ip()
    print("cgroup peak of the node is readable:", node("cat /sys/fs/cgroup/memory.peak").strip())
    if variant == "base":
        binaries()
    empty = fresh(variant, [], f"empty-{variant}", ip)
    small = {"echo", "caddy-stripped"}
    for app in APPS:
        if variant != "base" and app in small:
            continue
        scale(app, 1)
        for i in range(2):
            fresh(variant, [app], f"{app}-{variant}-{i}", ip, empty, show=variant in ("base", "nolimit") and i == 0)
        scale(app, 0)
    for app in APPS:
        scale(app, 1)
    time.sleep(20)  # let every application finish its own start before the agent starts
    for i in range(3):
        fresh(variant, list(APPS), f"all-{variant}-{i}", ip, empty, show=i == 0)


main()
