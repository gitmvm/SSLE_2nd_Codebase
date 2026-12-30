import argparse
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DEFAULT_BALANCES = {"alice": 100, "bob": 100, "carol": 100, "dave": 100}


class BankStore:
    def __init__(self, variant_name: str, os_name: str, lib_name: str):
        self.variant_name = variant_name
        self.os_name = os_name
        self.lib_name = lib_name
        self.lock = threading.RLock()
        self.balances = dict(DEFAULT_BALANCES)
        self.applied = {}
        self.history = []

    def reset(self):
        with self.lock:
            self.balances = dict(DEFAULT_BALANCES)
            self.applied = {}
            self.history = []
            return self.snapshot()

    def sync_state(self, snap: dict):
        with self.lock:
            if isinstance(snap.get("balances"), dict):
                for k, v in snap["balances"].items():
                    if k not in self.balances:
                        self.balances[k] = int(v)
            if isinstance(snap.get("history"), list):
                for item in snap["history"]:
                    if not isinstance(item, dict) or not item.get("ok"):
                        continue
                    tx_id = str(item.get("tx_id", "")).strip()
                    if not tx_id or tx_id in self.applied:
                        continue
                    sender = str(item.get("sender", "")).strip()
                    recipient = str(item.get("recipient", "")).strip()
                    amount = int(item.get("amount", 0))
                    if sender in self.balances and recipient in self.balances and amount > 0:
                        self.balances[sender] -= amount
                        self.balances[recipient] += amount
                    rec = dict(item)
                    rec["duplicate"] = False
                    self.applied[tx_id] = rec
                    self.history.append(dict(rec))
            return self.snapshot()

    def transfer(self, req: dict):
        tx_id = str(req.get("tx_id", "")).strip()
        sender = str(req.get("sender", "")).strip()
        recipient = str(req.get("recipient", "")).strip()
        amount = int(req.get("amount", 0))

        with self.lock:
            if tx_id and tx_id in self.applied:
                rec = dict(self.applied[tx_id])
                rec["duplicate"] = True
                rec["balances"] = dict(self.balances)
                return 200, rec

            if not tx_id or sender not in self.balances or recipient not in self.balances:
                return 400, {"ok": False, "error": "invalid_account_or_tx_id"}
            if sender == recipient or amount <= 0:
                return 400, {"ok": False, "error": "invalid_transfer_params"}
            if self.balances[sender] < amount:
                return 409, {"ok": False, "error": "insufficient_funds", "balances": dict(self.balances)}

            self.balances[sender] -= amount
            self.balances[recipient] += amount
            rec = {
                "ok": True,
                "duplicate": False,
                "tx_id": tx_id,
                "sender": sender,
                "recipient": recipient,
                "amount": amount,
                "variant": self.variant_name,
            }
            if tx_id:
                self.applied[tx_id] = dict(rec)
            self.history.append(dict(rec))
            out = dict(rec)
            out["balances"] = dict(self.balances)
            return 200, out

    def snapshot(self):
        with self.lock:
            return {
                "ok": True,
                "variant": self.variant_name,
                "os": self.os_name,
                "lib": self.lib_name,
                "balances": dict(self.balances),
                "applied_count": len(self.applied),
                "history": list(self.history),
            }


def make_handler(store: BankStore):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _send_json(self, code: int, obj: dict):
            raw = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b"{}"
            return json.loads(body.decode("utf-8"))

        def do_GET(self):
            if self.path == "/health":
                self._send_json(200, {
                    "ok": True,
                    "variant": store.variant_name,
                    "os": store.os_name,
                    "lib": store.lib_name,
                })
            elif self.path == "/balances":
                self._send_json(200, {"ok": True, "balances": store.snapshot()["balances"]})
            elif self.path == "/state":
                self._send_json(200, store.snapshot())
            else:
                self._send_json(404, {"ok": False, "error": "not_found"})

        def do_POST(self):
            try:
                data = self._read_json()
            except Exception:
                self._send_json(400, {"ok": False, "error": "invalid_json"})
                return

            if self.path == "/transfer":
                code, resp = store.transfer(data)
                self._send_json(code, resp)
            elif self.path == "/reset":
                self._send_json(200, store.reset())
            elif self.path == "/sync_state":
                self._send_json(200, store.sync_state(data))
            else:
                self._send_json(404, {"ok": False, "error": "not_found"})

        def log_message(self, fmt, *args):
            return

    return Handler


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=6001)
    ap.add_argument("--variant", default="py-http-server")
    ap.add_argument("--os", dest="os_name", default="debian")
    ap.add_argument("--lib", default="http.server")
    args = ap.parse_args()

    store = BankStore(args.variant, args.os_name, args.lib)
    srv = ThreadingHTTPServer((args.host, args.port), make_handler(store))
    srv.serve_forever()


if __name__ == "__main__":
    main()
