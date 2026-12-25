#!/usr/bin/env bash
# Starts a 3-node OpenSearch cluster in docker on one machine.
set -euo pipefail
IMAGE=${IMAGE:-opensearchproject/opensearch:3.9.0}
HEAP=${HEAP:-2g}

sudo sysctl -qw vm.max_map_count=262144
docker network create os >/dev/null
for i in 1 2 3; do
  docker run -d --name os$i --network os -p 920$i:9200 --ulimit nofile=65536:65536 \
    -e cluster.name=lab -e node.name=os$i \
    -e discovery.seed_hosts=os1,os2,os3 \
    -e cluster.initial_cluster_manager_nodes=os1,os2,os3 \
    -e DISABLE_SECURITY_PLUGIN=true -e DISABLE_INSTALL_DEMO_CONFIG=true \
    -e DISABLE_PERFORMANCE_ANALYZER_AGENT_CLI=true \
    -e "OPENSEARCH_JAVA_OPTS=-Xms$HEAP -Xmx$HEAP" \
    "$IMAGE" >/dev/null
done
tries=0
until curl -fs 'http://127.0.0.1:9201/_cluster/health?wait_for_nodes=3&timeout=5s' | grep -q '"timed_out":false'; do
  tries=$((tries + 1))
  if [ "$tries" -gt 90 ]; then docker logs os1 | tail -50; exit 1; fi
  sleep 2
done
