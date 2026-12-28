#!/usr/bin/env python3
"""Constant HTTPS load on OpenSearch: large search responses on kept connections, bulk writes, new connections.

usage: osload.py <password> <seconds> <searchers> <search rps each> <bulk rps> <new connections per second> <out.json>
Writes [end time, latency ms, kind, status, response bytes] per request.
"""
import base64
import http.client
import json
import random
import ssl
import sys
import threading
import time

password, seconds, searchers, search_rps, bulk_rps, churn_rps, out = sys.argv[1:8]
END = time.time() + float(seconds)
CTX = ssl._create_unverified_context()
AUTH = {"Authorization": "Basic " + base64.b64encode(f"admin:{password}".encode()).decode()}
records = []
lock = threading.Lock()
rnd = random.Random(1)
BULK = "".join('{"index":{}}\n' + json.dumps({"text": " ".join("%08x" % rnd.getrandbits(32) for _ in range(105))}) + "\n"
               for _ in range(500)).encode()


def connect():
    return http.client.HTTPSConnection("127.0.0.1", 9200, context=CTX, timeout=30)


def loop(kind, rps, keep):
    if rps <= 0:
        return
    conn = connect() if keep else None
    nxt = time.time()
    r = random.Random(threading.get_ident())
    while time.time() < END:
        start = time.time()
        status, size = 0, 0
        try:
            if not keep:
                conn = connect()
            if kind == "search":
                conn.request("GET", f"/docs/_search?size=1000&from={r.randrange(0, 9000)}", headers=AUTH)
            elif kind == "bulk":
                conn.request("POST", "/ingest/_bulk", body=BULK,
                             headers={**AUTH, "Content-Type": "application/x-ndjson"})
            else:
                conn.request("GET", "/_cluster/health", headers=AUTH)
            resp = conn.getresponse()
            size = len(resp.read())
            status = resp.status
            if not keep:
                conn.close()
        except Exception:  # noqa: BLE001
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
            if keep:
                conn = connect()
        now = time.time()
        with lock:
            records.append([now, (now - start) * 1000, kind, status, size])
        nxt = max(nxt + 1 / rps, now - 1)
        if nxt > now:
            time.sleep(nxt - now)


threads = [threading.Thread(target=loop, args=("search", float(search_rps), True)) for _ in range(int(searchers))]
threads.append(threading.Thread(target=loop, args=("bulk", float(bulk_rps), True)))
threads.append(threading.Thread(target=loop, args=("churn", float(churn_rps), False)))
for t in threads:
    t.start()
for t in threads:
    t.join()
json.dump(records, open(out, "w"))
