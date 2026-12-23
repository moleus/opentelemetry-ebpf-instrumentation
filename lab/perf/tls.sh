#!/usr/bin/env bash
# A second Kafka broker with a TLS listener, and TLS clients on three libraries: librdkafka with OpenSSL,
# sarama and kafka-go on Go TLS, and the Java client.
set -euo pipefail
here=$(dirname "$0")
dir=$(mktemp -d)
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=kafka-tls \
  -addext "subjectAltName=DNS:kafka-tls-0.kafka-tls.kafka.svc.cluster.local" -keyout "$dir/key.pem" -out "$dir/ca.pem" 2>/dev/null
cat "$dir/key.pem" "$dir/ca.pem" > "$dir/keystore.pem"
for ns in kafka billing; do
  kubectl -n $ns create secret generic kafka-tls --from-file="$dir/keystore.pem" --from-file="$dir/ca.pem"
done
kubectl apply -f "$here/tls.yaml"
kubectl -n kafka rollout status statefulset/kafka-tls --timeout=300s
kubectl -n billing rollout status deploy --timeout=300s
