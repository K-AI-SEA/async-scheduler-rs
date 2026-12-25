#!/usr/bin/env python3
"""Crash and outage checks: python3 checks/reliability.py [once crash pause restart rolling]
Needs docker and an image (IMAGE, default async-scheduler-rs:check). The checks run side by side, each on its own
network with 3 replicas, a Redis and a receiver that counts calls."""
import collections, concurrent.futures as cf, json, os, subprocess, sys, time, urllib.parse, urllib.request

IMAGE = os.environ.get("IMAGE", "async-scheduler-rs:check")
RECEIVER = """
import http.server, json, threading, time
calls = []
class H(http.server.BaseHTTPRequestHandler):
    def handle_any(self):
        self.rfile.read(int(self.headers.get('Content-Length') or 0))
        if self.path == '/_calls': body = json.dumps(calls).encode()
        else:
            calls.append([self.path, time.time()]); body = b''
            if self.path.startswith('/slow'): time.sleep(20)
        self.send_response(200); self.send_header('Content-Length', str(len(body))); self.end_headers(); self.wfile.write(body)
    do_GET = do_POST = handle_any
    def log_message(self, *_): pass
class S(http.server.ThreadingHTTPServer): request_queue_size = 512
S(('', 8080), H).serve_forever()
"""


def docker(*args): return subprocess.run(["docker", *args], capture_output=True, text=True, check=True).stdout.strip()


class Stack:
    def __init__(self, name): self.name = f"asrs-{name}"; self.replicas = ["s1", "s2", "s3"]

    def __enter__(self):
        self.clean(); docker("network", "create", self.name)
        self.run("redis", "redis:7-alpine", "redis-server", "--appendonly", "yes")
        self.run("receiver", "python:3.13-alpine", "python", "-c", RECEIVER, ports=True)
        for s in self.replicas:
            self.run(s, IMAGE, ports=True, env=["Scheduler__Storage=Redis", "Scheduler__RedisConnectionString=redis:6379"])
        assert all(self.healthy(s) for s in self.replicas), "not healthy"
        return self

    def __exit__(self, *_): self.clean()

    def clean(self):
        ids = subprocess.run(["docker", "ps", "-aq", "--filter", f"label=stack={self.name}"], capture_output=True, text=True).stdout.split()
        if ids: docker("rm", "-f", *ids)
        subprocess.run(["docker", "network", "rm", self.name], capture_output=True)

    def run(self, service, image, *command, ports=False, env=()):
        options = [x for e in env for x in ("-e", e)] + (["-p", "127.0.0.1:0:8080"] if ports else [])
        docker("run", "-d", "--name", f"{self.name}-{service}", "--label", f"stack={self.name}", "--network", self.name, "--network-alias", service, *options, image, *command)

    def do(self, action, service, *options): docker(action, *options, f"{self.name}-{service}")

    def http(self, service, path, method="GET"):
        port = docker("port", f"{self.name}-{service}", "8080/tcp").splitlines()[0]
        with urllib.request.urlopen(urllib.request.Request(f"http://{port}{path}", method=method), timeout=40) as r: return r.read()

    def healthy(self, service, timeout=30):
        def check():
            try: return bool(self.http(service, "/health"))
            except Exception: return False
        return wait(check, timeout)

    def job(self, service, path, route="enqueue", **query):
        self.http(service, f"/v1/jobs/http/{route}?" + urllib.parse.urlencode({"destinationUrl": f"http://receiver:8080{path}", **query}), "POST")

    def calls(self, path): return [t for p, t in json.loads(self.http("receiver", "/_calls")) if p.startswith(path)]


def wait(check, timeout):
    end = time.time() + timeout
    while time.time() < end:
        if check(): return True
        time.sleep(.25)
    return False


def once(s):
    """300 jobs over 3 replicas: each is called exactly once."""
    with cf.ThreadPoolExecutor(20) as pool: list(pool.map(lambda i: s.job(s.replicas[i % 3], f"/a/{i}", delay=2), range(300)))
    wait(lambda: len(s.calls("/a/")) >= 300, 20); time.sleep(5)
    paths = collections.Counter(p for p, _ in json.loads(s.http("receiver", "/_calls")))
    return len(paths) == 300 and set(paths.values()) == {1}, dict(jobs=len(paths), most_calls=max(paths.values()))


def crash(s):
    """kill -9 the only worker in mid-call, start another: the job runs again."""
    s.do("stop", "s2"); s.do("stop", "s3"); s.job("s1", "/slow"); wait(lambda: s.calls("/slow"), 10)
    s.do("kill", "s1"); killed = time.time(); s.do("start", "s2")
    ok = wait(lambda: len(s.calls("/slow")) == 2, 50)
    return ok, dict(rerun_after_s=round(s.calls("/slow")[-1] - killed, 1))


def outage(s, *actions):
    """Lose Redis in mid-call: workers stay up, the call in flight runs once, later jobs run."""
    s.job("s1", "/slow"); s.job("s1", "/pending", delay=8); wait(lambda: s.calls("/slow"), 10); time.sleep(2)
    for action in actions: action()
    up = all(s.healthy(r) for r in s.replicas); s.job("s1", "/after")
    fired = wait(lambda: s.calls("/after") and s.calls("/pending"), 20); time.sleep(35)
    runs = {p: len(s.calls(p)) for p in ("/slow", "/pending", "/after")}
    return up and fired and set(runs.values()) == {1}, dict(healthy=up, runs=runs)


def pause(s): return outage(s, lambda: s.do("pause", "redis"), lambda: time.sleep(15), lambda: s.do("unpause", "redis"))
def restart(s): return outage(s, lambda: s.do("restart", "redis"))


def rolling(s):
    """A job every 2 s while each replica restarts in turn: no slot is missed or doubled."""
    s.job("s1", "/tick", "recurring", id="t", cron="*/2 * * * * *"); wait(lambda: s.calls("/tick"), 10)
    for r in s.replicas: s.do("restart", r); s.healthy(r); time.sleep(4)
    slots = [int(t) // 2 for t in s.calls("/tick")]
    missed = len(range(min(slots), max(slots) + 1)) - len(set(slots))
    return missed == 0 and len(slots) == len(set(slots)), dict(fired=len(slots), missed=missed, doubled=len(slots) - len(set(slots)))


def run(check):
    started = time.time()
    try:
        with Stack(check.__name__) as stack: ok, detail = check(stack)
    except Exception as e: ok, detail = False, repr(e)
    print(f"{'PASS' if ok else 'FAIL'} {check.__name__:8} {json.dumps(detail)}  ({time.time() - started:.0f} s)", flush=True)
    return ok


if __name__ == "__main__":
    checks = dict(once=once, crash=crash, pause=pause, restart=restart, rolling=rolling)
    picked = [checks[name] for name in sys.argv[1:] or checks]
    with cf.ThreadPoolExecutor() as pool: sys.exit(not all(list(pool.map(run, picked))))
