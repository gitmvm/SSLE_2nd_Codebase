import argparse
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from config import NODES, QUORUM_SIZE
from network import RPCServer, send_rpc
from state_machine import BankingStateMachine


class MultiPaxosNode:
    def __init__(self, node_id, leader_id=0):
        self.node_id = node_id
        self.leader_id = leader_id
        self.sm = BankingStateMachine()
        self.lock = threading.Lock()
        self.commit_lock = threading.Lock()
        self.log = {}
        self.next_slot = 0
        self.last_applied = -1
        self.epoch = 1
        self.prepared_epoch = None

    def _apply_ready(self):
        while (self.last_applied + 1) in self.log:
            self.last_applied += 1
            self.sm.apply(self.log[self.last_applied])

    def handle(self, path, payload):
        if path == "/prepare_leader":
            with self.lock:
                self.leader_id = payload["ballot"][1]
                return {"ok": True, "log": {str(k): v for k, v in self.log.items()}}
        if path == "/accept":
            with self.lock:
                self.leader_id = payload["ballot"][1]
                return {"ok": True}
        if path == "/commit":
            slot = int(payload["slot"])
            leader_hint = payload.get("leader_id")
            with self.lock:
                self.log[slot] = payload["op"]
                if slot >= self.next_slot:
                    self.next_slot = slot + 1
                missing = any(s not in self.log for s in range(self.last_applied + 1, slot))
            if missing:
                targets = [leader_hint] if leader_hint is not None and leader_hint != self.node_id else []
                targets += [i for i in NODES if i != self.node_id and i not in targets]
                for tid in targets:
                    sync_r = send_rpc(tid, "/sync", {"from_slot": self.last_applied + 1}, timeout=0.5)
                    if sync_r and sync_r.get("ok"):
                        with self.lock:
                            for k, v in sync_r.get("log", {}).items():
                                s = int(k)
                                self.log[s] = v
                                if s >= self.next_slot:
                                    self.next_slot = s + 1
                        if all(s in self.log for s in range(self.last_applied + 1, slot + 1)):
                            break
            with self.lock:
                res = None
                while (self.last_applied + 1) in self.log:
                    self.last_applied += 1
                    res = self.sm.apply(self.log[self.last_applied])
                out = {"ok": True, "balances": dict(self.sm.balances)}
                if res is not None and not res.get("ok", True):
                    out["ok"] = False
                    if "error" in res:
                        out["error"] = res["error"]
                return out
        if path == "/sync":
            with self.lock:
                return {
                    "ok": True,
                    "log": {str(k): v for k, v in self.log.items() if k >= int(payload.get("from_slot", 0))},
                }
        if path == "/state":
            with self.lock:
                return {
                    "node_id": self.node_id,
                    "leader_id": self.leader_id,
                    "last_applied": self.last_applied,
                    "balances": dict(self.sm.balances),
                }
        if path == "/request":
            return self.handle_request(payload)
        return {"ok": False}

    def promote(self):
        with self.lock:
            self.epoch += 1
            self.leader_id = self.node_id
            ballot = [self.epoch, self.node_id]
        with ThreadPoolExecutor(max_workers=5) as ex:
            reps = [f.result() for f in [ex.submit(send_rpc, i, "/prepare_leader", {"ballot": ballot}) for i in NODES]]
        if len([r for r in reps if r and r.get("ok")]) < QUORUM_SIZE:
            return False
        with self.lock:
            for r in reps:
                if r and r.get("log"):
                    for k, v in r["log"].items():
                        self.log[int(k)] = v
            max_s = max(self.log.keys(), default=-1)
            noop_slots = []
            for s in range(max_s + 1):
                if s not in self.log:
                    self.log[s] = {"op": "noop"}
                    noop_slots.append(s)
            self.next_slot = max_s + 1
            self.prepared_epoch = self.epoch
            self._apply_ready()
        for s in noop_slots:
            op_noop = self.log[s]
            with ThreadPoolExecutor(max_workers=5) as ex:
                futs = [
                    ex.submit(send_rpc, i, "/commit", {"slot": s, "op": op_noop, "leader_id": self.node_id}, 0.5)
                    for i in NODES
                    if i != self.node_id
                ]
                for f in futs:
                    f.result()
        return True

    def catch_up(self):
        for i in NODES:
            if i == self.node_id:
                continue
            r = send_rpc(i, "/sync", {"from_slot": self.last_applied + 1}, timeout=0.5)
            if r and r.get("ok"):
                with self.lock:
                    for k, v in r.get("log", {}).items():
                        s = int(k)
                        self.log[s] = v
                        if s >= self.next_slot:
                            self.next_slot = s + 1
                    self._apply_ready()
                break

    def handle_request(self, op):
        if op.get("op") == "balance":
            return self.sm.apply(op)
        if self.node_id != self.leader_id:
            fwd = send_rpc(self.leader_id, "/request", op, timeout=1.2)
            if fwd is not None:
                return fwd
            if not self.promote():
                return {"ok": False, "error": "leader down"}
        if self.prepared_epoch != self.epoch and not self.promote():
            return {"ok": False, "error": "prepare failed"}
        with self.lock:
            slot = self.next_slot
            self.next_slot += 1
            ballot = [self.epoch, self.node_id]
        with ThreadPoolExecutor(max_workers=5) as ex:
            accs = [
                f.result()
                for f in [ex.submit(send_rpc, i, "/accept", {"ballot": ballot, "slot": slot, "op": op}, 0.35) for i in NODES]
            ]
        if len([a for a in accs if a and a.get("ok")]) < QUORUM_SIZE:
            return {"ok": False, "error": "quorum lost"}
        with self.commit_lock:
            with ThreadPoolExecutor(max_workers=5) as ex:
                def _send_commit(target_id):
                    for _ in range(2):
                        r = send_rpc(target_id, "/commit", {"slot": slot, "op": op, "leader_id": self.node_id}, timeout=0.5)
                        if r and r.get("ok"):
                            return r
                        time.sleep(0.02)
                    return None
                futs = [
                    ex.submit(_send_commit, i)
                    for i in NODES
                    if i != self.node_id
                ]
                for f in futs:
                    f.result()
            res = self.handle("/commit", {"slot": slot, "op": op, "leader_id": self.node_id})
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                with self.lock:
                    if self.last_applied >= slot:
                        res["balances"] = dict(self.sm.balances)
                        break
                time.sleep(0.05)
            return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--leader", type=int, default=0)
    args = ap.parse_args()
    node = MultiPaxosNode(args.id, leader_id=args.leader)
    cfg = NODES[args.id]
    RPCServer(cfg["ip"], cfg["port"], node.handle).start()
    node.catch_up()
    while True:
        time.sleep(1)
