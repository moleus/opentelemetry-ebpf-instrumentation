import json, sys, time, urllib.request, pathlib
cases = [  # name, attributes in, name out, attributes out
 ("GET /a", {"url.full": "https://api.example.com/v1/a?email=jane.doe@example.com&phone=100200300", "url.query": "email=jane.doe@example.com"}, "GET /a", {"url.full": "https://api.example.com/v1/a"}),
 ("GET /login.html;jsessionid=ABC123", {"url.path": "/login.html;TCSESSIONID=ABC123"}, "GET /login.html", {"url.path": "/login.html"}),
 ("GET /u/jane@example.com", {"url.path": "/u/jane%40example.com/orders", "http.route": "/u/jane+x@mail.example.co.uk"}, "GET /u/<email>", {"url.path": "/u/<email>/orders", "http.route": "/u/<email>"}),
 ("orders process", {"messaging.destination.name": "team.orders-v1", "server.address": "db.example.com", "server.port": 443, "http.response.status_code": 200, "url.full": "http://svc:8080/healthy", "http.request.header.host": ["svc.example.com"]}, "orders process", {"messaging.destination.name": "team.orders-v1", "server.address": "db.example.com", "server.port": 443, "http.response.status_code": 200, "url.full": "http://svc:8080/healthy", "http.request.header.host": ["svc.example.com"]}),
 ("GET /a?email=jane", {}, "GET /a", {}),
 ("GET http://svc:8080/a;jsessionid=1", {}, "GET http://svc:8080/a", {}),
 ("/a/b?token=1&x=2 y", {}, "/a/b", {}),
 ("SELECT * FROM t WHERE id = ?; COMMIT", {}, "SELECT * FROM t WHERE id = ?; COMMIT", {}),
 ("lookup user?", {}, "lookup user?", {}),
 ("HTTP GET /a?x=1", {}, "HTTP GET /a", {}),
 ("fetch https://api.example.com/v1/a?email=jane.doe@example.com now", {}, "fetch https://api.example.com/v1/a", {}),
 ("orders process", {"messaging.client.id": "orders-1", "http.route": "/v1/{id}", "url.template": "/v1/*", "client.address": "caller.shop"}, "orders process", {"messaging.client.id": "orders-1", "http.route": "/v1/{id}", "url.template": "/v1/*", "client.address": "caller.shop"}),
 ("GET /x", {"http.url": "http://svc/x?a=1#f", "http.target": "/x?a=1"}, "GET /x", {"http.url": "http://svc/x", "http.target": "/x"}),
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
