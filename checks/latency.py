"""Callback latency of running schedulers: python latency.py <host>... from a container named lat-rx on their network."""
import datetime, http.server, sys, threading, time, urllib.parse, urllib.request

got = {}


class Receiver(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        got.setdefault(self.path, time.time())
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()

    def log_message(self, *_): pass


def post(url): urllib.request.urlopen(urllib.request.Request(url, data=b"", method="POST"), timeout=10).read()
def dest(path): return urllib.parse.quote(f"http://lat-rx:9000{path}", safe="")


def show(name, expected):
    late = sorted((got[p] - t) * 1000 for p, t in expected.items() if p in got)
    pct = lambda p: late[min(len(late) - 1, int(len(late) * p))]
    print(f"{name:24} got {len(late)}/{len(expected)}  min {late[0]:7.1f}  p50 {pct(.5):7.1f}  p99 {pct(.99):7.1f} ms", flush=True)


server = http.server.ThreadingHTTPServer(("0.0.0.0", 9000), Receiver)
threading.Thread(target=server.serve_forever, daemon=True).start()
for name in sys.argv[1:]:
    jobs = f"http://{name}:8080/v1/jobs/http"
    for _ in range(60):
        try: urllib.request.urlopen(f"http://{name}:8080/health", timeout=2); break
        except Exception: time.sleep(.5)
    post(f"{jobs}/enqueue?destinationUrl={dest(f'/{name}/warm')}"); time.sleep(2)
    now, due = {}, {}
    for i in range(60):
        path = f"/{name}/now/{i}"; now[path] = time.time()
        post(f"{jobs}/enqueue?destinationUrl={dest(path)}"); time.sleep(.05)
    base = time.time() + 3
    for i in range(60):
        path = f"/{name}/at/{i}"; due[path] = base + i * .137
        at = datetime.datetime.fromtimestamp(due[path], datetime.timezone.utc).isoformat().replace("+00:00", "Z")
        post(f"{jobs}/schedule?scheduledTime={urllib.parse.quote(at)}&destinationUrl={dest(path)}")
    end = max(due.values()) + 8
    while time.time() < end and not all(p in got for p in due): time.sleep(.1)
    show(f"{name} now", now); show(f"{name} scheduled", due)
