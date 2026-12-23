"""Synthetic Claude, Codex or OpenCode host for active_input.rs.

No model and no network beyond loopback. The test controls it through files in
the working directory: `end-<n>` ends turn n, `end` ends the active turn and is
removed, and `fault` holds the name of the one fault that native input meets
until the test removes the file. Every native input the host takes becomes one
line of `inputs`. The file `busy` exists while a turn runs.

With `BRIDGE_HOOK` set to a real `bridge-hook`, the host also reports its
session and turns to the Bridge at `BRIDGE_HOOK_CHANNEL`. Text that a hook
answers becomes a line of `inputs` with the hook's event name, because the real
harness would add it to the model's context.
"""

import http.server
import json
import os
import queue
import select
import subprocess
import sys
import threading
import time

lock = threading.RLock()
turn = 0
active = False
queued = []
listeners = []
known = set()
hooks = queue.Queue()


def fault():
    try:
        with open("fault") as file:
            return file.read()
    except FileNotFoundError:
        return ""


def emit(frame):
    with lock:
        print(json.dumps(frame), flush=True)


def record(text):
    with lock, open("inputs", "a") as file:
        file.write(json.dumps({"text": text, "active": active, "turn": turn}) + "\n")


def hook(event):
    """Runs the real hook as a direct child, as a harness does."""
    harness = {"claude": "claude-code"}.get(sys.argv[1], sys.argv[1])
    done = subprocess.run(
        [os.environ["BRIDGE_HOOK"], os.environ["BRIDGE_HOOK_CHANNEL"], harness],
        input=json.dumps({"hook_event_name": event, "session_id": "s", "cwd": os.getcwd()}),
        capture_output=True, text=True, timeout=20, check=False)
    if done.stdout.strip() or done.stderr.strip():
        with lock, open("inputs", "a") as file:
            file.write(json.dumps({"text": done.stdout, "diagnostic": done.stderr,
                                   "active": active, "hook": event}) + "\n")


def lifecycle(event):
    """Reports a turn change in order, off the thread that answers the harness."""
    if "BRIDGE_HOOK" in os.environ:
        hooks.put(event)


def report():
    while True:
        hook(hooks.get())


def begin():
    global turn, active
    turn += 1
    active = True
    open("busy", "w").close()
    lifecycle("UserPromptSubmit")
    return f"turn-{turn}"


def released():
    """Whether the test allows the active turn to end: `end-<turn>`, or `end` once."""
    if os.path.exists(f"end-{turn}"):
        return True
    try:
        os.remove("end")
    except FileNotFoundError:
        return False
    return True


def turns(ended):
    """Ends the active turn once the test allows it, and the host with its test."""
    global active
    parent = os.getppid()
    while os.getppid() == parent:
        with lock:
            if active and released():
                active = False
                os.remove("busy")
                lifecycle("Stop")
                ended(f"turn-{turn}")
        time.sleep(0.01)
    os._exit(1)


def claude():
    replayed = None

    def replay(frame):
        nonlocal replayed
        if fault() != "silent":
            replayed = frame["uuid"]
            emit({**frame, "isReplay": True, "session_id": "s"})

    def ended(_):
        """Names the turn's last replayed input, as Claude does."""
        nonlocal replayed
        emit({"type": "result", "subtype": "success", "is_error": False,
              "session_id": "s", "result": "NOT_A_FINISH", "usage": {},
              "user_message_uuid": replayed})
        replayed = None
        if queued:
            begin()
            for frame in queued:
                replay(frame)
            queued.clear()

    threading.Thread(target=turns, args=(ended,), daemon=True).start()
    emit({"type": "system", "subtype": "init", "session_id": "s"})
    buffer = b""
    while True:
        if fault() == "closed":
            os.close(0)
            open("closed", "w").close()
            # Stays for the turn it is in and exits once its result is out.
            while True:
                time.sleep(0.01)
                with lock:
                    if not active:
                        os._exit(0)
        if not select.select([0], [], [], 0.01)[0]:
            continue
        chunk = os.read(0, 65536)
        if not chunk:
            return
        buffer += chunk
        while b"\n" in buffer:
            line, buffer = buffer.split(b"\n", 1)
            frame = json.loads(line)
            with lock:
                record(frame["message"]["content"][0]["text"])
                if active:
                    queued.append(frame)
                else:
                    begin()
                    replay(frame)


def codex():
    def ended(name):
        emit({"method": "turn/completed", "params": {
            "threadId": "s", "turn": {"id": name, "status": "completed", "items": []}}})

    threading.Thread(target=turns, args=(ended,), daemon=True).start()
    fixed = {
        "initialize": {},
        "model/list": {"data": [{"id": "fixture"}]},
        "config/read": {"config": json.loads(os.environ.get("CONFIG", "{}"))},
        "mcpServerStatus/list": json.loads(os.environ["CATALOG"]),
        "turn/interrupt": {},
    }
    for line in sys.stdin:
        call = json.loads(line)
        method, params = call["method"], call.get("params") or {}
        if "id" not in call:
            continue

        def reply(result):
            emit({"id": call["id"], "result": result})

        with lock:
            if method in fixed:
                reply(fixed[method])
            elif method == "thread/start":
                modern = "permissions" in params
                reply(json.loads(os.environ["MODERN" if modern else "LEGACY"]))
            elif method == "turn/start":
                record(params["input"][0]["text"])
                name = begin()
                if fault() != "silent":
                    reply({"turn": {"id": name}})
            elif method == "turn/steer":
                if fault() == "boundary" or not active:
                    emit({"id": call["id"], "error": {
                        "code": -32600, "message": "no active turn to steer"}})
                    continue
                assert params["expectedTurnId"] == f"turn-{turn}"
                record(params["input"][0]["text"])
                if fault() == "garbled":
                    emit({"id": call["id"]})
                elif fault() != "silent":
                    reply({"turnId": f"turn-{turn}"})


class Server(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    session = None

    def log_message(self, *_):
        pass

    def answer(self, value):
        body = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def current(self):
        idle = None if active or not turn else turn
        return {"data": {**Server.session, "time": {"idle": idle}}}

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/api/event":
            self.send_response(200)
            self.send_header("content-type", "text/event-stream")
            self.end_headers()
            self.wfile.flush()
            listeners.append(self.wfile)
            threading.Event().wait()
        with lock:
            self.answer({
                "/api/info": {"version": "2.3.0", "pid": os.getpid()},
                "/api/model": {"data": [
                    {"id": "model", "providerID": "prov", "enabled": True}]},
                "/api/agent": {"data": [
                    {"id": "agent-run", "mode": "primary", "system": os.environ["PROMPT"],
                     "permissions": json.loads(os.environ["PERMISSIONS"])}]},
                "/api/mcp": {"data": []},
                "/api/session/s": self.current() if Server.session else None,
            }.get(path, {"data": []}))

    def do_POST(self):
        length = int(self.headers.get("content-length") or 0)
        body = json.loads(self.rfile.read(length) or b"{}")
        if self.path == "/api/session":
            Server.session = {"id": "s", **body}
            return self.answer(self.current())
        if self.path.endswith("/wait"):
            while active:
                time.sleep(0.005)
            return self.answer({})
        if not self.path.endswith("/prompt"):
            return self.answer({})
        with lock:
            assert body["delivery"] in ("steer", "queue")
            if body["id"] not in known:
                known.add(body["id"])
                record(body["text"])
                if not active:
                    begin()
        if fault() == "silent":
            threading.Event().wait()
        if fault() == "garbled":
            return self.answer({"data": {}})
        return self.answer({"data": {
            "id": body["id"], "sessionID": "s", "payload": {"text": body["text"]}}})


def opencode():
    def ended(_):
        frame = b'data: {"type":"session.idle","data":{"sessionID":"s"}}\n\n'
        for stream in listeners:
            stream.write(frame)
            stream.flush()

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Server)
    threading.Thread(target=turns, args=(ended,), daemon=True).start()
    emit({"url": f"http://127.0.0.1:{server.server_port}"})
    server.serve_forever()


if "BRIDGE_HOOK" in os.environ:
    hook("SessionStart")
    threading.Thread(target=report, daemon=True).start()
{"claude": claude, "codex": codex, "opencode": opencode}[sys.argv[1]]()
