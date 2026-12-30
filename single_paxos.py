import argparse
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from config import NODES, QUORUM_SIZE
from network import RPCServer, send_rpc
from state_machine import BankingStateMachine


class SinglePaxosNode:
    def __init__(self, node_id):
        self.node_id = node_id
        self.sm = BankingStateMachine(accounts=["global"], initial_balance=100.0)
        self.lock = threading.Lock()
        self.promised = None
        self.accepted_id = None
        self.accepted_val = None
        self.learned = None
        self.counter = 0

    def handle(self, path, payload):
        with self.lock:
            if path == "/prepare":
                n = tuple(payload["proposal_id"])
                if self.promised is None or n > self.promised:
                    self.promised = n
                    return {
                        "ok": True,
                        "accepted_id": list(self.accepted_id) if self.accepted_id else None,
                        "accepted_val": self.accepted_val,
                    }
                return {"ok": False}
            if path == "/accept":
                n = tuple(payload["proposal_id"])
                if self.promised is None or n >= self.promised:
                    self.promised = n
                    self.accepted_id = n
                    self.accepted_val = payload["value"]
                    return {"ok": True}
                return {"ok": False}
            if path == "/learn":
                if self.learned is None:
                    self.learned = payload["value"]
                    self.sm.apply(self.learned)
                return {"ok": True, "balances": dict(self.sm.balances)}
            if path == "/state":
                return {"learned": self.learned, "balances": dict(self.sm.balances)}
        if path == "/propose":
            return self.propose(payload)
        return {"ok": False}

    def propose(self, op):
        for _ in range(5):
            with self.lock:
                self.counter += 1
                n = [self.counter, self.node_id]
            with ThreadPoolExecutor(max_workers=5) as ex:
                preps = [f.result() for f in [ex.submit(send_rpc, i, "/prepare", {"proposal_id": n}) for i in NODES]]
            ok_preps = [p for p in preps if p and p.get("ok")]
            if len(ok_preps) < QUORUM_SIZE:
                time.sleep(0.05)
                continue
            chosen = op
            best_id = None
            for p in ok_preps:
                if p.get("accepted_id") is not None:
                    aid = tuple(p["accepted_id"])
                    if best_id is None or aid > best_id:
                        best_id = aid
                        chosen = p["accepted_val"]
            with ThreadPoolExecutor(max_workers=5) as ex:
                accs = [
                    f.result()
                    for f in [ex.submit(send_rpc, i, "/accept", {"proposal_id": n, "value": chosen}) for i in NODES]
                ]
            if len([a for a in accs if a and a.get("ok")]) < QUORUM_SIZE:
                time.sleep(0.05)
                continue
            with ThreadPoolExecutor(max_workers=5) as ex:
                for i in NODES:
                    ex.submit(send_rpc, i, "/learn", {"value": chosen})
            return self.handle("/learn", {"value": chosen})
        return {"ok": False, "error": "no quorum"}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True)
    args = ap.parse_args()
    node = SinglePaxosNode(args.id)
    cfg = NODES[args.id]
    RPCServer(cfg["ip"], cfg["port"], node.handle).start()
    while True:
        time.sleep(1)
