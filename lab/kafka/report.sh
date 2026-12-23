#!/usr/bin/env bash
# Prints the reader rows of messaging_process_duration_seconds_count twice, so that
# series that stopped growing are visible.
set -uo pipefail
nodes=$(kubectl get nodes -l role -o jsonpath='{range .items[*]}{.status.addresses[?(@.type=="InternalIP")].address}{"\n"}{end}')

# owner topic group count
rows() {
  for n in $nodes; do curl -s -m 10 "http://$n:9465/metrics"; done |
    grep '^messaging_process_duration_seconds_count{' |
    awk '{
      o=t=g="-"; n=$NF
      if (match($0, /k8s_owner_name="[^"]*"/)) o=substr($0, RSTART+16, RLENGTH-17)
      if (match($0, /messaging_destination_name="[^"]*"/)) t=substr($0, RSTART+28, RLENGTH-29)
      if (match($0, /messaging_consumer_group_name="[^"]+"/)) g=substr($0, RSTART+31, RLENGTH-32)
      sum[o" "t" "g]+=n
    } END {for (k in sum) print k, sum[k]}' | sort
}

grouped() { rows | awk '$1=="consumer" && $3=="billing.consumer" {s+=$4} END {print s+0}'; }

wait_grouped() {
  for _ in $(seq 1 120); do
    [ "$(grouped)" -ge "$1" ] && return 0
    sleep 5
  done
  echo "billing.consumer reads with a group never reached $1"
  rows
  exit 1
}

keyed() { awk '{print $1"|"$2"|"$3, $4}' "$1" | LC_ALL=C sort -k1,1; }

wait_grouped 100
rows > /tmp/first
wait_grouped $(($(grouped) + 600))
rows > /tmp/second
echo "## owner topic group reads_first reads_second"
LC_ALL=C join -a1 -a2 -e0 -o 0,1.2,2.2 <(keyed /tmp/first) <(keyed /tmp/second) | tr '|' ' '
echo "## restarts"
kubectl -n obi get pods -o custom-columns=NAME:.metadata.name,RESTARTS:.status.containerStatuses[0].restartCount
