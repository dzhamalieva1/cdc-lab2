import json
import os
import threading
import time
import uuid
import urllib.request
import queue

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vc = {}
seen = {}
pending = []
kv_store = {}
kv_counters = {}
balance = 1000
snapshots = {}
transfer_ids = set()
messages = []
received_ids = set()
lock = threading.Lock()
outgoing = {peer: queue.Queue() for peer in PEERS}
def happens_before(a, b):
    nodes = set(a) | set(b)

    return (
        all(a.get(n, 0) <= b.get(n, 0) for n in nodes)
        and any(a.get(n, 0) < b.get(n, 0) for n in nodes)
    )


def merge_version(key, version):
    versions = kv_store.get(key, [])

    for old in versions:
        if old["vc"] == version["vc"]:
            return

        if happens_before(version["vc"], old["vc"]):
            return

    versions = [
        old for old in versions
        if not happens_before(old["vc"], version["vc"])
    ]

    versions.append(version)
    kv_store[key] = versions

def deliver_pending():
    global lamport

    while True:
        delivered = False

        for message in pending[:]:
            ready = all(
                seen.get(node, 0) >= count
                for node, count in message["seen"].items()
            )

            if not ready:
                continue

            lamport = max(
                lamport, message["lamport"]
            ) + 1

            for node, counter in message["vc"].items():
                vc[node] = max(vc.get(node, 0), counter)

            vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

            messages.append(message)

            sender = message["from"]
            seen[sender] = seen.get(sender, 0) + 1

            pending.remove(message)
            delivered = True

        if not delivered:
            break

def send_message(peer, message,endpoint="/receive"):
    while True:
        try:
            request = urllib.request.Request(
                f"http://{peer}{endpoint}",
                data=json.dumps(message).encode(),
                headers={"Content-Type": "application/json"},
                method="POST"
            )

            with urllib.request.urlopen(request, timeout=1):
                return

        except Exception:
            time.sleep(0.5)

def start_snapshot(snapshot_id):
    if snapshot_id in snapshots:
        return False

    snapshots[snapshot_id] = {
        "balance": balance,
        "in_flight": {},
        "markers": set()
    }

    for peer in PEERS:
        peer_id = peer.split(":")[0]
        snapshots[snapshot_id]["in_flight"][peer_id] = []

    return True


def snapshot_result(snapshot_id):
    state = snapshots[snapshot_id]

    return {
        "done": len(state["markers"]) == len(PEERS),
        "balance": state["balance"],
        "in_flight": state["in_flight"]
    }


def record_transfer(sender, amount):
    for state in snapshots.values():
        if sender not in state["markers"]:
            if sender in state["in_flight"]:
                state["in_flight"][sender].append(amount)

def channel_worker(peer):
    while True:
        endpoint, data = outgoing[peer].get()

        try:
            send_message(peer, data, endpoint)
        finally:
            outgoing[peer].task_done()


def send_markers(snapshot_id):
    for peer in PEERS:
        outgoing[peer].put((
            "/marker",
            {
                "id": snapshot_id,
                "from": NODE_ID
            }
        ))


for peer in PEERS:
    threading.Thread(
        target=channel_worker,
        args=(peer,),
        daemon=True
    ).start()

class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(
            self.rfile.read(
                int(self.headers.get("Content-Length", 0))
            ) or "{}"
        )


    def do_GET(self):
        if self.path == "/balance":
            with lock:
                result = {"balance": balance}
            return self.reply(200, result)

        if self.path.startswith("/snapshot/"):
            snapshot_id = self.path.split("/")[-1]

            with lock:
                if snapshot_id not in snapshots:
                    return self.reply(404, {"error": "unknown snapshot"})

                result = snapshot_result(snapshot_id)
                data = json.dumps(result)

            return self.reply(200, json.loads(data))
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        if self.path.startswith("/kv/"):
            key = self.path[4:]

            with lock:
                versions = list(kv_store.get(key, []))

            return self.reply(200, {"versions": versions})

        self.reply(404, {"error": "not implemented"})


    def do_POST(self):
        global lamport, balance

        if self.path == "/transfer":
            data = self.body()
            amount = data["amount"]
            target = data["to"]

            peer = next(
                (p for p in PEERS if p.split(":")[0] == target),
                None
            )

            if peer is None or amount <= 0:
                return self.reply(400, {"error": "invalid transfer"})

            with lock:
                balance -= amount
                outgoing[peer].put((
                    "/receive_transfer",
                    {
                        "id": str(uuid.uuid4()),
                        "from": NODE_ID,
                        "amount": amount
                    }
                ))

            return self.reply(200, {"ok": True})

        if self.path == "/receive_transfer":
            data = self.body()

            with lock:
                if data["id"] not in transfer_ids:
                    transfer_ids.add(data["id"])
                    record_transfer(data["from"], data["amount"])
                    balance += data["amount"]

            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())

            with lock:
                start_snapshot(snapshot_id)
                send_markers(snapshot_id)

            return self.reply(200, {"id": snapshot_id})

        if self.path == "/marker":
            data = self.body()
            snapshot_id = data["id"]

            with lock:
                first = start_snapshot(snapshot_id)
                snapshots[snapshot_id]["markers"].add(data["from"])

                if first:
                    send_markers(snapshot_id)

            return self.reply(200, {"ok": True})
        if self.path == "/say":
            data = self.body()

            with lock:
                lamport += 1
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc),
                    "seen": dict(seen)
                }

                messages.append(message)
                received_ids.add(message["id"])
                seen[NODE_ID] = seen.get(NODE_ID, 0) + 1
                deliver_pending()

            for peer in PEERS:
                threading.Thread(
                    target=send_message,
                    args=(peer, message),
                    daemon=True
                ).start()

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            message = self.body()

            with lock:
                if message["id"] not in received_ids:
                    received_ids.add(message["id"])
                    pending.append(message)
                    deliver_pending()

            return self.reply(200, {"ok": True})

        if self.path == "/replicate":
            data = self.body()

            with lock:
                merge_version(data["key"], data["version"])

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            data = self.body()

            with lock:
                context = dict(data.get("context", {}))

                counter = max(
                    kv_counters.get(key, 0),
                    context.get(NODE_ID, 0)
                ) + 1

                kv_counters[key] = counter
                context[NODE_ID] = counter

                version = {
                    "value": data["value"],
                    "vc": context
                }

                merge_version(key, version)

            for peer in PEERS:
                threading.Thread(
                    target=send_message,
                    args=(
                        peer,
                        {"key": key, "version": version},
                        "/replicate"
                    ),
                    daemon=True
                ).start()

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})
    def log_message(self, *args):
        pass

ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()
