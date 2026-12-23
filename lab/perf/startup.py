#!/usr/bin/env python3
"""Peak memory of the agent while it starts on a node with several large Go executables."""
import json
import time

import run

NODE = "lab-worker"
APPS = ["alloy", "thanos", "prometheus", "argocd"]
ROUNDS = run.ROUNDS


def main():
    run.sh("kubectl apply -f lab/memory/apps.yaml")
    for app in APPS:
        run.sh(f"kubectl -n apps patch deploy {app} --type merge -p "
               "'{\"spec\":{\"template\":{\"spec\":{\"nodeSelector\":{\"role\":\"server\"}}}}}'")
        run.sh(f"kubectl -n apps scale deploy/{app} --replicas=1")
    for app in APPS:
        run.sh(f"kubectl -n apps rollout status deploy/{app} --timeout=400s")
    time.sleep(30)
    for rnd in range(ROUNDS):
        for name in run.NAMES:
            run.stop_agent()
            path = run.manifest(name)
            run.sh(f"kubectl apply -f {path}")
            run.sh("kubectl -n obi rollout status ds/obi --timeout=300s", check=False)
            time.sleep(45)
            m = run.sh(f"docker exec {NODE} bash -c 'p=$(pgrep -x obi); "
                       "d=/sys/fs/cgroup$(awk -F: \"\\$1==0{print \\$3}\" /proc/$p/cgroup); "
                       "echo $(cat $d/memory.peak) $(cat $d/memory.current) $(awk \"/^anon /{print \\$2}\" $d/memory.stat)'",
                       check=False).split()
            restarts = run.sh("kubectl -n obi get pods -l app=obi -o jsonpath="
                              "'{.items[*].status.containerStatuses[*].restartCount}'", check=False)
            logs = run.sh(f"kubectl -n obi logs ds/obi --all-pods=true --tail=-1", check=False)
            seen = sorted({a for a in APPS + ["temporal", "kafka"] if "instrumenting process" in logs
                           and any(a in line and "instrumenting process" in line for line in logs.splitlines())})
            res = {"variant": name, "round": rnd, "restarts": restarts, "instrumented": seen,
                   "skipped_large": logs.count("Skipping Go offset inspection")}
            if len(m) == 3:
                res.update({k: round(int(v) / run.MB, 1) for k, v in zip(("peak", "current", "anon"), m)})
            print("START " + json.dumps(res), flush=True)


main()
