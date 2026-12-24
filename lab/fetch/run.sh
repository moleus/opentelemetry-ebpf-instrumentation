#!/usr/bin/env bash
# One scenario: cluster, brokers, clients, agent, then two windows of measurement.
# Environment: KAFKA RATE PARTITIONS TLS IMAGE CLIENTS; optional WRITERS SIZE WINDOW LDFLAGS DEBUG OUT.
set -Eeuo pipefail
export WRITERS="${WRITERS:-}" WINDOW="${WINDOW:-120}" SIZE="${SIZE:-1}"
OUT="${OUT:-/tmp/out}"
mkdir -p "$OUT"

trap 'kubectl -n obi get pods 2>/dev/null; kubectl -n obi logs ds/obi --tail=40 2>/dev/null | cut -c1-600' ERR
deployments() { kubectl get deploy -A -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name}{"\n"}{end}' | grep -E '^(billing|shop)/'; }
ready() { for d in $(deployments); do kubectl -n "${d%/*}" rollout status "deploy/${d#*/}" --timeout=240s; done; }
topics() {
  for c in $CLIENTS $WRITERS; do echo "orders-$c"; done
  if [ -n "${MULTI:-}" ]; then for c in $CLIENTS; do echo "orders-$c-2"; done; fi
}

kind create cluster --config lab/fetch/kind.yaml --wait 120s
docker build -q --build-arg LDFLAGS="${LDFLAGS:-}" -t lab.local/load:1 lab/fetch/load
kind load docker-image lab.local/load:1 --name lab

python3 lab/fetch/apps.py > /tmp/apps.json
jq '.items |= map(select(.kind != "Deployment"))' /tmp/apps.json | kubectl apply -f -
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=kafka -keyout /tmp/key.pem -out /tmp/ca.pem 2>/dev/null
cat /tmp/key.pem /tmp/ca.pem > /tmp/keystore.pem
for ns in kafka billing shop; do
  kubectl -n "$ns" create secret generic kafka-tls --from-file=/tmp/keystore.pem --from-file=/tmp/ca.pem
done
kubectl -n kafka rollout status statefulset/kafka --timeout=420s
for t in $(topics); do
  kubectl -n kafka exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-0.kafka.kafka.svc.cluster.local:9092 \
    --create --topic "$t" --partitions "$PARTITIONS" --replication-factor 3
done
kubectl apply -f /tmp/apps.json
ready

sed -e "s#__IMAGE__#${IMAGE}#" -e "s#__RATIO__#0#" -e "s#__FEATURES__#application_red#" -e "s#__NETWORK__##" \
  -e "s#^      port: 9465#      port: 9465\n      ttl: 1h#" -e "s#,obi,legacy}#,obi,local-path-storage}#" \
  lab/graph/obi.yaml | sed '/^    otel_traces_export:/,/^      instrumentations: \[http, kafka\]/d' > /tmp/obi.yaml
if [ -n "${DEBUG:-}" ]; then
  sed -i -e "s#^    log_level: info#    log_level: ${LOG_LEVEL:-info}\n    trace_printer: text#" -e 's#^    ebpf:#    ebpf:\n      bpf_debug: true#' /tmp/obi.yaml
fi
kubectl apply -f /tmp/obi.yaml
kubectl -n obi rollout status ds/obi --timeout=300s

if [ -z "${DEBUG:-}" ]; then
  sleep 45
  python3 lab/fetch/report.py before-reconnect | tee "$OUT/before.md"
fi
kubectl -n billing get deploy -o name | xargs -r kubectl -n billing rollout restart
kubectl -n shop get deploy -o name | xargs -r kubectl -n shop rollout restart
ready
sleep 75
if [ -n "${DEBUG:-}" ]; then
  # What the clients are linked with, for the libraries the agent cannot see.
  for p in $(kubectl -n billing get pods -o name); do
    echo "== $p"
    kubectl -n billing exec "$p" -- sh -c 'cat /proc/1/maps | awk "{print \$6}" | grep -E "ssl|crypto|rdkafka" | sort -u' || true
  done > "$OUT/maps.txt" 2>&1
  # Which TLS symbols the librdkafka of the Python wheel keeps.
  if kubectl -n billing get deploy/rdnew >/dev/null 2>&1; then
    kubectl -n billing exec deploy/rdnew -- sh -c 'cat /usr/local/lib/python3.13/site-packages/confluent_kafka.libs/librdkafka*' > /tmp/librdkafka.so
    for t in --syms --dyn-syms; do
      echo "== $t"
      readelf -W "$t" /tmp/librdkafka.so | grep -E "Symbol table| (SSL_read|SSL_write|SSL_read_ex|SSL_write_ex|BIO_write|SSL_free|rd_kafka_new)(@|$)" || true
    done > "$OUT/symbols.txt" 2>&1
  fi
  # One line per attached uprobe: the same file and offset twice means duplicate events.
  sudo "$(command -v bpftool || find /usr/lib/linux-tools* -name bpftool | head -1)" perf list > "$OUT/perf-links.txt" 2>&1 || true
  sudo "$(command -v bpftool || find /usr/lib/linux-tools* -name bpftool | head -1)" link list > "$OUT/links.txt" 2>&1 || true
  if [ "${LOG_LEVEL:-info}" = debug ]; then
    kubectl -n obi logs ds/obi --all-pods=true --prefix | grep -iE "uprobe target|executable identity|already instrumented|instrumenting process|uprobe_register|reusing|attaching|kprobe" > "$OUT/attach.txt" || true
  fi
  since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  sudo timeout 20 cat /sys/kernel/tracing/trace_pipe > "$OUT/bpf.txt" || true
  kubectl -n obi logs ds/obi --all-pods=true --prefix --since-time="$since" > "$OUT/obi.txt" || true
fi
python3 lab/fetch/report.py after-reconnect | tee "$OUT/after.md"
kubectl -n billing get pods -o wide
kubectl -n shop get pods
