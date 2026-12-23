#!/usr/bin/env bash
# usage: obi.sh <kafka capture bytes> <javaagent true|false>
set -euo pipefail
sed -e "s#__IMAGE__#${IMAGE}#" -e "s#__RATIO__#0#" -e "s#__FEATURES__#application_red#" -e "s#__NETWORK__##" \
  -e "s#kafka: 8192#kafka: $1#" -e "s#^      port: 9465#      port: 9465\n      ttl: 1h#" \
  -e "/^    javaagent:/{n;s/enabled: true/enabled: $2/}" \
  "$(dirname "$0")/obi.yaml" | sed '/^    otel_traces_export:/,/^      instrumentations: \[http, kafka\]/d' > /tmp/obi.yaml
sed -n '/obi-config.yml:/,/^---/p' /tmp/obi.yaml
kubectl apply -f /tmp/obi.yaml
kubectl -n obi rollout status ds/obi --timeout=300s
