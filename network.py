import json
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from config import NODES


class RPCServer:
    def __init__(self, host, port, handler_fn):
        self.server = ThreadingHTTPServer((host, port), self._make_handler(handler_fn))

    def _make_handler(self, handler_fn):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", 0))
                raw = self.rfile.read(length).decode() if length > 0 else "{}"
                body = json.loads(raw or "{}")
                resp = json.dumps(handler_fn(self.path, body)).encode()
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(resp)))
                    self.end_headers()
                    self.wfile.write(resp)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass

            def log_message(self, *args):
                pass

        return Handler

    def start(self):
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


def send_rpc(node_id, path, payload, timeout=1.5):
    node = NODES[node_id]
    req = urllib.request.Request(
        f"http://{node['ip']}:{node['port']}{path}",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except Exception:
        return None
