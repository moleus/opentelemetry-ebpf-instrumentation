#!/usr/bin/env bash
# Turns the observed graph into a NetworkPolicy, checks that it blocks only the forbidden client,
# then stops OBI on all nodes with one patch and restores it.
set -uo pipefail
node_ip() { kubectl get node "$1" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}'; }
graph() { for n in lab-worker lab-worker2; do curl -s -m 10 "http://$(node_ip $n):9465/metrics"; done | grep '^traces_service_graph_request_total' | grep 'server="backend"' | sed -E 's/.*client="([^"]*)",client_k8s_namespace_name="([^"]*)".* ([0-9.e+]+)$/\2\/\1 \3/' | sort | awk '{a[$1]+=$2} END {for (k in a) print k, a[k]}' | sort; }
call() { kubectl -n "$1" exec "deploy/$2" -- python3 -c 'import urllib.request,sys
try:
    urllib.request.urlopen("http://backend.orders:8080/api/items/9", timeout=3).read(); print("ok")
except Exception as e:
    print("blocked:", type(e).__name__)'; }
kprobes() { sudo cat /sys/kernel/debug/kprobes/list 2>/dev/null | wc -l; }
bpfprogs() { sudo bpftool prog show 2>/dev/null | grep -c '^[0-9]' || echo "bpftool missing"; }

echo "## kind version"; kind version
echo "## clients of orders/backend seen by OBI before the policy"
graph
echo "## calls before the policy"; echo "shop/frontend: $(call shop frontend)"; echo "legacy/intruder: $(call legacy intruder)"

echo "## policy built from the allowed part of the graph: only namespace shop may call orders"
kubectl apply -f - <<'YAML'
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: deny-all-traffic, namespace: orders}
spec: {podSelector: {}, policyTypes: [Ingress]}
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: allow-observed-ingress, namespace: orders}
spec:
  podSelector: {}
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector: {}
        - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: shop}}
YAML
blocked=no
for i in $(seq 1 12); do
  r=$(call legacy intruder); case "$r" in blocked*) blocked=yes; break;; esac; sleep 5
done
echo "## calls after the policy"; echo "shop/frontend: $(call shop frontend)"; echo "legacy/intruder: $(call legacy intruder) (enforced=$blocked)"
a=$(graph); sleep 30; b=$(graph)
echo "## graph counters, two readings 30 s apart (a blocked client stops growing)"; echo "$a"; echo "--"; echo "$b"

echo "## rollback: stop OBI on every node"
echo "kprobes before: $(kprobes); bpf programs before: $(bpfprogs)"
jvm=$(kubectl -n billing get pod -l app=reader-java -o jsonpath='{.items[0].metadata.name}')
echo "agent files mapped in the JVM before: $(kubectl -n billing exec "$jvm" -- sh -c 'grep -ci obi /proc/1/maps' 2>&1 | tail -1)"
t0=$(date +%s)
kubectl -n obi patch ds obi --type merge -p '{"spec":{"template":{"spec":{"nodeSelector":{"obi-off":"true"}}}}}'
for i in $(seq 1 60); do n=$(kubectl -n obi get pods -l app=obi --no-headers 2>/dev/null | wc -l); [ "$n" -eq 0 ] && break; sleep 1; done
echo "pods left: $n, seconds until no OBI pod: $(( $(date +%s) - t0 ))"
sleep 5
echo "kprobes after: $(kprobes); bpf programs after: $(bpfprogs)"
echo "agent files mapped in the JVM after: $(kubectl -n billing exec "$jvm" -- sh -c 'grep -ci obi /proc/1/maps' 2>&1 | tail -1)"
echo "shop/frontend after rollback: $(call shop frontend)"
echo "application pods with restarts:"; kubectl get pods -A --no-headers | grep -v -E 'kube-system|local-path|^obi ' | awk '$5 != "0" {print $1, $2, $5}'
echo "(end of list)"

echo "## restore"
t0=$(date +%s)
kubectl -n obi patch ds obi --type json -p '[{"op":"remove","path":"/spec/template/spec/nodeSelector"}]'
kubectl -n obi rollout status ds/obi --timeout=180s
echo "seconds until OBI is ready again: $(( $(date +%s) - t0 ))"
for i in $(seq 1 24); do graph | grep -q frontend && break; sleep 5; done
echo "graph after restore:"; graph
