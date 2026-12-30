import hashlib
import hmac
import json
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BFT_NODES = {
    0: {"name": "node0", "ip": "10.255.255.30", "port": 5000},
    1: {"name": "node1", "ip": "10.255.255.31", "port": 5000},
    2: {"name": "node2", "ip": "10.255.255.32", "port": 5000},
    3: {"name": "node3", "ip": "10.255.255.33", "port": 5000},
}

SHARED_SECRET = b"ssle-bft-demo-secret-key"
INITIAL_ACCOUNTS = ["alice", "bob", "carol", "dave"]
INITIAL_BALANCE = 100


def canonical_json(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def digest_obj(obj) -> str:
    return hashlib.sha256(canonical_json(obj).encode("utf-8")).hexdigest()


def sign_payload(payload: dict) -> str:
    body = canonical_json(payload).encode("utf-8")
    return hmac.new(SHARED_SECRET, body, hashlib.sha256).hexdigest()


def verify_envelope(envelope: dict) -> bool:
    if not isinstance(envelope, dict):
        return False
    payload = envelope.get("payload")
    sig = envelope.get("sig")
    if not isinstance(payload, dict) or not isinstance(sig, str):
        return False
    expected = sign_payload(payload)
    return hmac.compare_digest(expected, sig)


def wrap_message(sender_id: int, msg_type: str, data: dict) -> dict:
    payload = {
        "sender_id": sender_id,
        "msg_type": msg_type,
        "data": data,
    }
    return {"payload": payload, "sig": sign_payload(payload)}


class Ledger:
    def __init__(self, accounts=None, initial_balance=INITIAL_BALANCE):
        accts = accounts or INITIAL_ACCOUNTS
        self.balances = {a: int(initial_balance) for a in accts}
        self.applied_tx = {}  # tx_id -> result dict
        self.history = []

    def snapshot(self) -> dict:
        return {
            "balances": dict(self.balances),
            "applied_count": len(self.applied_tx),
            "applied_tx_ids": list(self.applied_tx.keys()),
            "history": list(self.history),
        }

    def apply_transfer(self, tx: dict) -> dict:
        if not isinstance(tx, dict):
            return {"ok": False, "error": "invalid_tx_format"}

        tx_id = tx.get("tx_id")
        sender = tx.get("sender")
        recipient = tx.get("recipient")
        amount = tx.get("amount")

        if not tx_id or not isinstance(tx_id, str):
            return {"ok": False, "error": "missing_tx_id"}

        if tx_id in self.applied_tx:
            cached = dict(self.applied_tx[tx_id])
            cached["duplicate"] = True
            cached["balances"] = dict(self.balances)
            return cached

        if sender not in self.balances or recipient not in self.balances:
            res = {"ok": False, "error": "unknown_account", "tx_id": tx_id}
            self.applied_tx[tx_id] = res
            return dict(res, balances=dict(self.balances))

        if sender == recipient:
            res = {"ok": False, "error": "same_account", "tx_id": tx_id}
            self.applied_tx[tx_id] = res
            return dict(res, balances=dict(self.balances))

        if type(amount) is not int or amount <= 0:
            res = {"ok": False, "error": "invalid_amount", "tx_id": tx_id}
            self.applied_tx[tx_id] = res
            return dict(res, balances=dict(self.balances))

        if self.balances[sender] < amount:
            res = {"ok": False, "error": "insufficient_funds", "tx_id": tx_id}
            self.applied_tx[tx_id] = res
            return dict(res, balances=dict(self.balances))

        self.balances[sender] -= amount
        self.balances[recipient] += amount
        rec = {
            "tx_id": tx_id,
            "sender": sender,
            "recipient": recipient,
            "amount": amount,
        }
        self.history.append(rec)
        res = {"ok": True, "tx_id": tx_id, "applied": rec}
        self.applied_tx[tx_id] = res
        return dict(res, balances=dict(self.balances))


class BFTRPCServer:
    def __init__(self, host: str, port: int, handler_fn):
        self.server = ThreadingHTTPServer((host, port), self._make_handler(handler_fn))

    def _make_handler(self, handler_fn):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", 0))
                raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
                try:
                    body = json.loads(raw or "{}")
                except Exception:
                    body = {}
                resp_obj = handler_fn(self.path, body)
                resp = json.dumps(resp_obj).encode("utf-8")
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


def send_bft_rpc(node_id: int, path: str, payload: dict, timeout: float = 1.0):
    cfg = BFT_NODES[node_id]
    req = urllib.request.Request(
        f"http://{cfg['ip']}:{cfg['port']}{path}",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None
