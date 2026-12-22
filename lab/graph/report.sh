#!/usr/bin/env bash
# Prints what one OBI variant exports. Arguments: variant name.
set -uo pipefail
variant=$1
nodes=$(kubectl get nodes -l role -o jsonpath='{range .items[*]}{.metadata.name}={.status.addresses[?(@.type=="InternalIP")].address}{"\n"}{end}')

fetch() { for n in $nodes; do curl -s -m 10 "http://${n#*=}:$1/metrics" | sed "s/^/${n%%=*} /"; done; }

want='traces_service_graph_request_total'
[ "$variant" = network ] && want='obi_network_flow_bytes_total'
for i in $(seq 1 60); do
  fetch 9465 | grep -q "$want" && break
  sleep 5
done
# Let every client make calls after the first series appears.
for i in $(seq 1 24); do
  fetch 9465 | grep -q 'messaging_process_duration_seconds_count' && break
  sleep 5
done

echo "## pods"
kubectl get pods -A -o wide | grep -v kube-system
echo "## obi-agent processes (rss kB, cpu time)"
for n in $nodes; do docker exec "${n%%=*}" sh -c 'ps -eo rss,cputime,etimes,args | grep "[o]bi-agent\|/obi " | cut -c1-80'; done
echo "## series per metric"
fetch 9465 | grep -v '^[^ ]* #' | awk '{print $2}' | sed 's/{.*//' | sort | uniq -c | sort -rn | head -40
echo "## service graph"
fetch 9465 | grep '^[^ ]* traces_service_graph_request_total' | sed -E 's/(client_service_namespace|server_service_namespace|client_k8s_cluster_name|server_k8s_cluster_name|source)="[^"]*",?//g' | sort | head -60
echo "## kafka readers and writers"
fetch 9465 | grep -E '^[^ ]* messaging_(process|client_operation)_duration_seconds_count' | sort | head -40
echo "## network flows"
fetch 9465 | grep -E '^[^ ]* obi_network' | sort | head -150
echo "## network series total"
fetch 9465 | grep -cE '^[^ ]* obi_network'
echo "## agent spans"
fetch 9466 | grep -E '^[^ ]* obi_agent_spans_(exported|dropped)_total'
echo "## spans seen by the collector: service, kind, name, client and server address"
kubectl -n obi get deploy otelcol >/dev/null 2>&1 && kubectl -n obi logs deploy/otelcol --tail=-1 2>/dev/null | awk '
  /service.name: Str/ {svc=$NF} /^ *Name *:/ {name=$NF} /^ *Kind *:/ {kind=$NF}
  /client.address: Str/ {ca=$NF} /server.address: Str/ {sa=$NF} /messaging.destination.name: Str/ {t=$NF}
  /messaging.operation.name: Str/ {op=$NF}
  /^Span #|^ResourceSpans #/ {if (name!="") print svc, kind, name, "client=" ca, "server=" sa, "topic=" t, "op=" op; name="";ca="";sa="";t="";op=""}
' | sort | uniq -c | sort -rn | head -40
echo "## obi log: warnings and errors (last 40)"
kubectl -n obi logs ds/obi --all-pods=true --tail=-1 2>/dev/null | grep -Ei 'level=(warn|error)' | cut -c1-300 | sort | uniq -c | sort -rn | head -40
echo "## restarts"
kubectl -n obi get pods -o custom-columns=NAME:.metadata.name,RESTARTS:.status.containerStatuses[0].restartCount,NODE:.spec.nodeName
