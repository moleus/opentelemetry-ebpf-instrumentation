import json, sys, time, urllib.request, pathlib
cases = [  # name, attributes in, name out, attributes out
 ("GET /a", {"url.full": "https://api.example.com/v1/a?email=jane.doe@example.com&phone=100200300", "url.query": "email=jane.doe@example.com&page=2"}, "GET /a", {"url.full": "https://api.example.com/v1/a?email=…&phone=…", "url.query": "email=…&page=…"}),
 ("GET /a?email=jane", {}, "GET /a?email=…", {}),
 ("/a/b?token=1234567890&x=2 y", {}, "/a/b?token=…&x=… y", {}),
 ("fetch https://api.example.com/v1/a?email=jane.doe@example.com now", {}, "fetch https://api.example.com/v1/a?email=… now", {}),
 ("GET /x", {"http.url": "http://svc/x?a=1#f", "http.target": "/x?a=1&flag&b=%7B%22q%22%3A1%7D&c="}, "GET /x", {"http.url": "http://svc/x?a=…#f", "http.target": "/x?a=…&flag&b=…&c="}),
 ("GET /t", {"url.full": "https://api.example.com/t?token=1234567890abcdef&filter=a=b&password=qwerty123"}, "GET /t", {"url.full": "https://api.example.com/t?token=…&filter=…&password=…"}),
 ("GET /t", {"url.full": "/t?ids[]=1&ids[]=2&next=https://b.example.com/p?q=5"}, "GET /t", {"url.full": "/t?ids[]=…&ids[]=…&next=…"}),
 ("orders process", {"messaging.destination.name": "team.orders-v1", "server.address": "db.example.com", "server.port": 443, "http.response.status_code": 200, "url.full": "http://svc:8080/healthy", "http.request.header.host": ["svc.example.com"], "http.route": "/v1/{id}", "url.template": "/v1/*"}, "orders process", {"messaging.destination.name": "team.orders-v1", "server.address": "db.example.com", "server.port": 443, "http.response.status_code": 200, "url.full": "http://svc:8080/healthy", "http.request.header.host": ["svc.example.com"], "http.route": "/v1/{id}", "url.template": "/v1/*"}),
 ("SELECT * FROM t WHERE id = ?; COMMIT", {"db.statement": "SELECT * FROM t WHERE a = ? AND b = 1"}, "SELECT * FROM t WHERE id = ?; COMMIT", {"db.statement": "SELECT * FROM t WHERE a = ? AND b = 1"}),
 ("lookup user?", {}, "lookup user?", {}),
]
def enc(v): return {"intValue": str(v)} if isinstance(v, int) else {"arrayValue": {"values": [enc(x) for x in v]}} if isinstance(v, list) else {"stringValue": v}
def dec(v):
    if "intValue" in v: return int(v["intValue"])
    if "arrayValue" in v: return [dec(x) for x in v["arrayValue"]["values"]]
    return v["stringValue"]
now = time.time_ns()
spans = [{"traceId": "%032x" % (i + 1), "spanId": "%016x" % (i + 1), "name": c[0], "kind": 3, "startTimeUnixNano": str(now), "endTimeUnixNano": str(now + 1), "attributes": [{"key": k, "value": enc(v)} for k, v in c[1].items()]} for i, c in enumerate(cases)]
body = json.dumps({"resourceSpans": [{"scopeSpans": [{"spans": spans}]}]}).encode()
for i in range(60):
    try:
        urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:4318/v1/traces", body, {"Content-Type": "application/json"}), timeout=5); break
    except OSError: time.sleep(1)
out = pathlib.Path(sys.argv[1]); 
for i in range(30):
    if out.exists() and out.read_text().strip(): break
    time.sleep(1)
got = {int(s["spanId"], 16): s for l in out.read_text().splitlines() if l for r in json.loads(l)["resourceSpans"] for ss in r["scopeSpans"] for s in ss["spans"]}
bad = 0
for i, c in enumerate(cases):
    s = got[i + 1]; a = {x["key"]: dec(x["value"]) for x in s.get("attributes", [])}
    ok = s["name"] == c[2] and a == c[3]; bad += not ok
    print("PASS" if ok else "FAIL", c[0], "->", s["name"], a)
sys.exit(bool(bad))
