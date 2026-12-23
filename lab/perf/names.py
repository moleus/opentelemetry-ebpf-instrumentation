#!/usr/bin/env python3
"""Which server name the service graph gets for a client, per way of addressing the server, and whether
Kafka over TLS and gRPC methods are seen. Prints one "NAMES {json}" line per variant and round."""
import json
import time

import run

LONG = "/items/" + "a1b2c3d4e5" * 40


def client(name, lang, url, gateway_ip, external_ip):
    if lang == "go":
        body = f"""          image: fortio/fortio:1.77.0
          args: ["load", "-qps", "5", "-c", "1", "-t", "0", "-loglevel", "error", "-allow-initial-errors", "{url}"]"""
    else:
        body = f"""          image: python:3.12-alpine
          command: ["python3", "-u", "-c"]
          args:
            - |
              import time, urllib.request
              while True:
                  try:
                      urllib.request.urlopen("{url}", timeout=3).read()
                  except Exception:
                      pass
                  time.sleep(0.2)"""
    return f"""---
apiVersion: apps/v1
kind: Deployment
metadata: {{name: {lang}-{name}, namespace: names}}
spec:
  selector: {{matchLabels: {{app: {lang}-{name}}}}}
  template:
    metadata: {{labels: {{app: {lang}-{name}}}}}
    spec:
      nodeSelector: {{role: client}}
      terminationGracePeriodSeconds: 1
      hostAliases:
        - {{ip: "{gateway_ip}", hostnames: ["shop-api.example.test"]}}
        - {{ip: "{external_ip}", hostnames: ["ext-api.example.test"]}}
      containers:
        - name: main
{body}
"""


def setup():
    run.sh("docker run -d --network kind --name extsrv nginx:1.29-alpine")
    external = run.sh("docker inspect -f '{{.NetworkSettings.Networks.kind.IPAddress}}' extsrv").strip()
    run.sh(f"kubectl apply -f {run.HERE}/names.yaml")
    run.sh("kubectl -n web rollout status deploy/gateway --timeout=200s")
    run.sh("kubectl -n legacy rollout status deploy/oldapi --timeout=200s")
    gateway = run.sh("kubectl -n web get svc gateway -o jsonpath='{.spec.clusterIP}'").strip()
    cases = {
        "gateway-host": "http://shop-api.example.test:8080/",
        "gateway-long-path": "http://shop-api.example.test:8080" + LONG,
        "external-name": "http://ext-api.example.test/",
        "external-name-long-path": "http://ext-api.example.test" + LONG,
        "external-ip": f"http://{external}/",
        "uninstrumented-service": "http://oldapi.legacy/",
    }
    manifest = "".join(client(n, lang, url, gateway, external) for n, url in cases.items() for lang in ("go", "py"))
    open("/tmp/names-clients.yaml", "w").write(manifest)
    run.sh("kubectl apply -f /tmp/names-clients.yaml")
    run.sh("kubectl -n names rollout status deploy --timeout=300s")
    print("external server address", external, "gateway", gateway)


def main():
    setup()
    ips = run.node_ips()
    for rnd in range(run.ROUNDS):
        for name in run.NAMES:
            run.deploy(name)
            run.sh("kubectl -n names rollout restart deploy")
            run.sh("kubectl -n names rollout status deploy --timeout=300s")
            time.sleep(25)
            before = run.scrape(ips)
            time.sleep(40)
            after = run.scrape(ips)
            edges, other, rpc = {}, {}, {}
            for key, v in after.items():
                _, metric, labels = key
                d = v - before.get(key, 0)
                if d <= 0:
                    continue
                if metric == "traces_service_graph_request_total":
                    lb = dict(labels)
                    if lb.get("client_k8s_namespace_name", lb.get("client_service_namespace")) == "names" \
                            or lb["client"].startswith(("go-", "py-")):
                        edges.setdefault(lb["client"], {}).setdefault(lb["server"], 0)
                        edges[lb["client"]][lb["server"]] += int(d)
                    elif "kafka" in lb["client"] + lb["server"] or lb["client"].startswith(("grpc", "https")):
                        k = f"{lb['client']}>{lb['server']}"
                        other[k] = other.get(k, 0) + int(d)
                elif metric.startswith("rpc_") and metric.endswith("_count"):
                    k = f"{metric}|{dict(labels).get('rpc_method', '')}"
                    rpc[k] = rpc.get(k, 0) + int(d)
                elif metric.startswith("messaging_") and metric.endswith("_count"):
                    k = run.pick(labels, "messaging_operation_name", "messaging_destination_name")
                    if "tls" in k:
                        other["topic " + k] = other.get("topic " + k, 0) + int(d)
            print("NAMES " + json.dumps({"variant": name, "round": rnd, "edges": edges, "other": other, "rpc": rpc},
                                        sort_keys=True), flush=True)


main()
