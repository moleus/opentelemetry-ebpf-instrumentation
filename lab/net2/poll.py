import http.client
import ssl
import sys

token = open("/var/run/secrets/kubernetes.io/serviceaccount/token").read()
ctx = ssl._create_unverified_context()
for ip in sys.argv[1:]:
    c = http.client.HTTPSConnection(ip, 10250, context=ctx, timeout=20)
    got = 0
    while got < 8 * 1024 * 1024:
        c.request("GET", "/metrics/cadvisor", headers={"Authorization": "Bearer " + token})
        r = c.getresponse()
        body = r.read()
        if r.status != 200:
            sys.exit(f"{ip}: {r.status} {body[:200]}")
        got += len(body)
    print(ip, got)
    c.close()
