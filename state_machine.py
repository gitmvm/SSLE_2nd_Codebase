import threading


class BankingStateMachine:
    def __init__(self, accounts=None, initial_balance=100.0):
        self.lock = threading.Lock()
        if accounts is None:
            accounts = ["europe", "africa", "asia", "north_america", "south_america"]
        self.balances = {a: float(initial_balance) for a in accounts}
        self.seen_ids = set()

    def apply(self, op):
        with self.lock:
            req_id = op.get("req_id")
            if req_id and op.get("op") != "balance":
                if req_id in self.seen_ids:
                    return {"ok": True, "duplicate": True, "balances": dict(self.balances)}
                self.seen_ids.add(req_id)

            kind = op.get("op")
            if kind == "noop":
                return {"ok": True, "balances": dict(self.balances)}
            if kind == "balance":
                acc = op["account"]
                return {"ok": acc in self.balances, "balance": self.balances.get(acc)}
            if kind == "deposit":
                acc, amt = op["account"], float(op["amount"])
                if acc not in self.balances or amt <= 0:
                    return {"ok": False, "error": "invalid deposit"}
                self.balances[acc] += amt
                return {"ok": True, "balances": dict(self.balances)}
            if kind == "withdraw":
                acc, amt = op["account"], float(op["amount"])
                if acc not in self.balances or amt <= 0 or self.balances[acc] - amt < 0:
                    return {"ok": False, "error": "insufficient funds or invalid amount", "balances": dict(self.balances)}
                self.balances[acc] -= amt
                return {"ok": True, "balances": dict(self.balances)}
            if kind == "transfer":
                src, dst, amt = op["source"], op["destination"], float(op["amount"])
                if src == dst or src not in self.balances or dst not in self.balances or amt <= 0 or self.balances[src] - amt < 0:
                    return {"ok": False, "error": "transfer rejected", "balances": dict(self.balances)}
                self.balances[src] -= amt
                self.balances[dst] += amt
                return {"ok": True, "balances": dict(self.balances)}
            return {"ok": False, "error": "unknown op"}
