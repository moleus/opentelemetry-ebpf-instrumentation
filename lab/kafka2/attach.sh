#!/usr/bin/env bash
# usage: attach.sh <javaagent true|false>
# Broker latency and restarts before and after OBI starts, and what OBI logs about the broker JVM.
set -uo pipefail
here=$(dirname "$0")
boot=kafka-0.kafka.kafka.svc.cluster.local:9092
broker() { kubectl -n kafka exec kafka-0 -- "$@"; }
latency() {
  echo "## e2e latency $1: $(date -u +%T)"
  for _ in 1 2 3; do
    kubectl -n billing exec deploy/consumer -- env KAFKA_HEAP_OPTS=-Xmx128m \
      /opt/kafka/bin/kafka-e2e-latency.sh "$boot" probe 2000 all 1000 2>&1 | grep -E 'Avg latency|Percentiles'
  done
}
state() {
  echo "restarts=$(kubectl -n kafka get pod kafka-0 -o jsonpath='{.status.containerStatuses[0].restartCount}') thread_dumps=$(kubectl -n kafka logs kafka-0 | grep -c 'Full thread dump') errors=$(kubectl -n kafka logs kafka-0 | grep -cE ' (ERROR|FATAL) ')"
}
broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders.created --partitions 3
broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic probe
kubectl apply -f "$here/load.yaml"
kubectl -n shop rollout status deploy/producer --timeout=180s
kubectl -n billing rollout status deploy/consumer --timeout=180s
sleep 30
echo "## broker process"
broker sh -c 'for p in /proc/[0-9]*; do c=$(tr "\0" " " < $p/cmdline 2>/dev/null); case "$c" in *java*kafka.Kafka*) echo "pid=${p#/proc/} user=$(grep ^Uid $p/status) flags=$(echo "$c" | grep -oE "[-]XX:[^ ]+" | tr "\n" " ")";; esac; done'
state
latency before
echo "## OBI starts: $(date -u +%T)"
"$here/obi.sh" 8192 "$1" > /tmp/obi.log 2>&1 || cat /tmp/obi.log
sleep 90
state
echo "## OBI log of the first start: java"
kubectl -n obi get pods -o wide --no-headers | awk '{print $1, $7}'
kubectl -n obi logs ds/obi --all-pods=true --prefix | grep -E 'javaagent|java agent|java attach|instrumenting process.*java' | cut -c1-330
latency after
echo "## restart OBI, a second attempt on a running broker: $(date -u +%T)"
kubectl -n obi rollout restart ds/obi
kubectl -n obi rollout status ds/obi --timeout=300s
sleep 90
state
latency after-restart
echo "## producer latency windows (UTC)"
kubectl -n shop logs deploy/producer --timestamps | grep 'records sent' | sed -E 's#^[0-9-]+T([0-9:]+)\.[0-9]+Z#\1#'
echo "## broker files of the attach mechanism"
broker sh -c 'ls -la /tmp | grep -E "java_pid|attach|opentelemetry|obi" || true'
echo "## broker log around attach"
kubectl -n kafka logs kafka-0 | grep -iE 'attach|agent|Full thread dump|OutOfMemory' | head -20
echo "## OBI log: java"
kubectl -n obi logs ds/obi --all-pods=true --prefix --timestamps | grep -iE 'java|jvm|attach' | cut -c1-260
echo "## topics and readers reported by the broker node and the clients"
nodes=$(kubectl get nodes -l role -o jsonpath='{range .items[*]}{.status.addresses[?(@.type=="InternalIP")].address}{"\n"}{end}')
for n in $nodes; do curl -s -m 10 "http://$n:9465/metrics"; done | grep -E '^messaging_[a-z_]+_count\{' |
  sed -E 's/^(messaging_[a-z_]+)_duration_seconds_count\{/\1 /' |
  awk '{m=$1; o=t=g=op="-"
    if (match($0, /k8s_owner_name="[^"]*"/)) o=substr($0, RSTART+16, RLENGTH-17)
    if (match($0, /messaging_destination_name="[^"]*"/)) t=substr($0, RSTART+28, RLENGTH-29)
    if (match($0, /messaging_consumer_group_name="[^"]+"/)) g=substr($0, RSTART+31, RLENGTH-32)
    if (match($0, /messaging_operation_name="[^"]+"/)) op=substr($0, RSTART+26, RLENGTH-27)
    print m, o, op, t, g}' | sort -u
