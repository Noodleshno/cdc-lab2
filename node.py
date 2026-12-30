import http.client
import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

NODE_ID = os.environ["NODE_ID"]
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}
TIMEOUT = 1
RETRY_PAUSE = 0.2
BATCH = 200

lock = threading.Lock()


#channels between nodes

outbox = {p: [] for p in PEERS}
wake = {p: threading.Condition(lock) for p in PEERS}
next_seq = {p: 1 for p in PEERS}
last_seq = {p: 0 for p in PEERS}

def broadcast(message):
    for peer in PEERS:
        send(peer, message)


def send(peer, message):
    outbox[peer].append({**message, "seq": next_seq[peer]})
    next_seq[peer] += 1
    wake[peer].notify()


def sender(peer):
    while True:
        with lock:
            while not outbox[peer]:
                wake[peer].wait()
            batch = outbox[peer][:BATCH]
        if post(PEERS[peer], {"from": NODE_ID, "messages": batch}):
            with lock:
                del outbox[peer][:len(batch)]
        else:
            time.sleep(RETRY_PAUSE)


def post(address, body):
    connection = http.client.HTTPConnection(address, timeout=TIMEOUT)
    try:
        connection.request("POST", "/internal", json.dumps(body), {"Content-Type": "application/json"})
        return connection.getresponse().status == 200
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def receive(peer, messages):
    handlers = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}
    with lock:
        for m in messages:
            if m["seq"] == last_seq[peer] + 1:
                last_seq[peer] = m["seq"]
                handlers[m["type"]](peer, m)


#parts 1-3: chat

log = []
waiting = []
lamport = 0
vc = {}
shown = {}


def show(message):
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def say(text):
    global lamport
    with lock:
        lamport += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc)}
        seen = dict(shown)
        show(message)
        broadcast({"type": "chat", "message": message, "seen": seen})
        return message


def on_chat(peer, m):
    waiting.append(m)
    while True:
        ready = next((w for w in waiting if is_ready(w)), None)
        if ready is None:
            return
        waiting.remove(ready)
        deliver(ready["message"])


def is_ready(m):
    return all(shown.get(node, 0) >= count for node, count in m["seen"].items())


def deliver(message):
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for node, count in message["vc"].items():
        vc[node] = max(vc.get(node, 0), count)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    show(message)


#part 4: replicated store

store = {}
writes = {}


def covers(x, y):
    return all(x.get(node, 0) >= count for node, count in y.items())


def put(key, value, context):
    with lock:
        counter = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
        writes[key] = counter
        version = {"value": value, "vc": {**context, NODE_ID: counter}}
        add_version(key, version)
        broadcast({"type": "kv", "key": key, "version": version})
        return version


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def on_kv(peer, m):
    add_version(m["key"], m["version"])


#part 6: bank account and Chandy-Lamport snapshot

balance = 1000
snapshots = {}

def transfer(to, amount):
    global balance
    with lock:
        if amount > balance:
            return False
        balance -= amount
        send(to, {"type": "money", "amount": amount})
        return True


def on_money(peer, m):
    global balance
    balance += m["amount"]
    for s in snapshots.values():
        if peer in s["open"]:
            s["in_flight"][peer].append(m["amount"])


def record(sid):
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast({"type": "marker", "id": sid})


def start_snapshot():
    sid = uuid.uuid4().hex
    with lock:
        record(sid)
    return sid


def on_marker(peer, m):
    if m["id"] not in snapshots:
        record(m["id"])
    snapshots[m["id"]]["open"].discard(peer)


#HTTP API

class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def route(self):
        name, _, argument = urlsplit(self.path).path.lstrip("/").partition("/")
        return name, unquote(argument)

    def do_GET(self):
        name, argument = self.route()
        if name == "health":
            return self.reply(200, {"node": NODE_ID})
        if name == "log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if name == "kv" and argument:
            with lock:
                versions = list(store.get(argument, []))
            return self.reply(200, {"versions": versions})
        if name == "balance":
            with lock:
                current = balance
            return self.reply(200, {"balance": current})
        if name == "snapshot":
            with lock:
                s = snapshots.get(argument)
                answer = s and {"done": not s["open"], "balance": s["balance"],
                                "in_flight": {p: list(x) for p, x in s["in_flight"].items()}}
            if answer:
                return self.reply(200, answer)
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        name, _ = self.route()
        body = self.body()
        if name == "say":
            if "text" not in body:
                return self.reply(400, {"error": "need 'text'"})
            return self.reply(200, say(body["text"]))
        if name == "internal":
            receive(body["from"], body["messages"])
            return self.reply(200, {})
        if name == "transfer":
            to, amount = body.get("to"), body.get("amount")
            if to not in PEERS or type(amount) is not int or amount <= 0:
                return self.reply(400, {"error": "need another node in 'to' and a positive integer 'amount'"})
            if not transfer(to, amount):
                return self.reply(409, {"error": "not enough money"})
            return self.reply(200, {"ok": True})
        if name == "snapshot":
            return self.reply(200, {"id": start_snapshot()})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        name, key = self.route()
        body = self.body()
        if name == "kv" and key:
            if "value" not in body:
                return self.reply(400, {"error": "need 'value'"})
            return self.reply(200, put(key, body["value"], body.get("context") or {}))
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


if __name__ == "__main__":
    for p in PEERS:
        threading.Thread(target=sender, args=(p,), daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
