#!/usr/bin/env bash
set -Eeuo pipefail
trap 'kubectl get pods -A; kubectl -n obi logs ds/obi --tail=30 | cut -c1-400; kubectl -n kafka logs kafka-0 --tail=20 | cut -c1-300' ERR
kind create cluster --config lab/fetch/kind.yaml --wait 120s
docker build -q -t lab.local/load:1 lab/fetch/load
kind load docker-image lab.local/load:1 --name lab
for ns in kafka shop billing; do kubectl create namespace "$ns"; done
san=DNS:kafka-0.kafka.kafka.svc.cluster.local,DNS:kafka-1.kafka.kafka.svc.cluster.local,DNS:kafka-2.kafka.kafka.svc.cluster.local
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=kafka -addext "subjectAltName=$san" -keyout /tmp/key.pem -out /tmp/ca.pem 2>/dev/null
cat /tmp/key.pem /tmp/ca.pem > /tmp/keystore.pem
kubectl -n kafka create secret generic kafka-tls --from-file=/tmp/keystore.pem --from-file=/tmp/ca.pem
python3 -u lab/broker/run.py | tee /tmp/broker.txt
