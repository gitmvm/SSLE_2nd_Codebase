import argparse
import json
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from bft_common import (
    BFT_NODES,
    BFTRPCServer,
    Ledger,
    canonical_json,
    send_bft_rpc,
    verify_envelope,
    wrap_message,
)


class OM1Node:
    def __init__(self, node_id: int, mode: str = "om1"):
        self.node_id = node_id
        self.mode = mode  # "naive" | "om1"
        self.ledger = Ledger()
        self.lock = threading.Lock()

        self.equivocate_map = None
        self.corrupt_relay_to = None
        self.drop_relay_peers = set()
        self.rounds = {}

    def _get_round(self, tx_id: str) -> dict:
        if tx_id not in self.rounds:
            self.rounds[tx_id] = {
                "proposer_id": None,
                "direct": {},   # sender_id -> tx_or_None
                "relayed": {},  # relay_sender_id -> tx_or_None
                "decided": False,
                "outcome": None,
            }
        return self.rounds[tx_id]

    def reset_state(self):
        with self.lock:
            self.ledger = Ledger()
            self.rounds = {}
            self.equivocate_map = None
            self.corrupt_relay_to = None
            self.drop_relay_peers = set()

    def _build_peer_votes(self, r: dict) -> dict:
        # Start with value received directly from proposer for each peer slot,
        # then overwrite with explicit relay value received from that peer.
        votes = {nid: None for nid in sorted(BFT_NODES.keys())}
        proposer_id = r["proposer_id"]
        prop_tx = r["direct"].get(proposer_id) if proposer_id is not None else None
        for nid in BFT_NODES:
            if prop_tx is not None:
                votes[nid] = prop_tx
        for peer_id, tx in r["relayed"].items():
            votes[peer_id] = tx
        return votes

    def _compute_majority_or_abort(self, votes_by_peer: dict) -> str | None:
        tokens = []
        for nid in sorted(BFT_NODES.keys()):
            val = votes_by_peer.get(nid)
            if not isinstance(val, dict) or not val.get("tx_id"):
                tokens.append("__ABORT__")
            else:
                tokens.append(canonical_json(val))

        counts = Counter(tokens)
        best_token, best_count = counts.most_common(1)[0]
        if best_token == "__ABORT__":
            return None
        if best_count > len(BFT_NODES) // 2:
            return best_token
        return None

    def _finalize(self, tx_id: str, require_all: bool = False) -> dict:
        r = self._get_round(tx_id)
        if r["decided"] and r["outcome"] is not None:
            return r["outcome"]

        proposer_id = r["proposer_id"]
        if proposer_id is None:
            return {"ok": False, "status": "pending_proposer"}

        other_peers = [nid for nid in BFT_NODES if nid != self.node_id and nid != proposer_id]
        have_all_relays = set(other_peers).issubset(set(r["relayed"].keys()))
        votes = self._build_peer_votes(r)
        chosen_raw = self._compute_majority_or_abort(votes)

        if not require_all and not (have_all_relays and chosen_raw is not None):
            return {"ok": False, "status": "collecting_relays"}

        r["decided"] = True
        if chosen_raw is None:
            outcome = {
                "ok": False,
                "decision": "ABORT",
                "tx_id": tx_id,
                "balances": dict(self.ledger.balances),
            }
            r["outcome"] = outcome
            return outcome

        tx = json.loads(chosen_raw)
        apply_res = self.ledger.apply_transfer(tx)
        outcome = {
            "ok": apply_res.get("ok", False),
            "decision": "COMMIT" if apply_res.get("ok") else "REJECTED",
            "tx_id": tx_id,
            "result": apply_res,
            "balances": dict(self.ledger.balances),
        }
        r["outcome"] = outcome
        return outcome

    def handle(self, path: str, payload: dict) -> dict:
        if path == "/reset":
            self.reset_state()
            return {"ok": True, "node_id": self.node_id, "state": self.ledger.snapshot()}

        if path == "/state":
            with self.lock:
                return {
                    "node_id": self.node_id,
                    "mode": self.mode,
                    "faults": {
                        "equivocate": self.equivocate_map is not None,
                        "corrupt_relay": self.corrupt_relay_to is not None,
                        "drop_relay_peers": sorted(self.drop_relay_peers),
                    },
                    "state": self.ledger.snapshot(),
                }

        if path == "/set_fault":
            with self.lock:
                ftype = payload.get("type")
                if ftype == "clear":
                    self.equivocate_map = None
                    self.corrupt_relay_to = None
                    self.drop_relay_peers = set()
                elif ftype == "equivocate":
                    raw_map = payload.get("peer_tx_map", {})
                    self.equivocate_map = {int(k): v for k, v in raw_map.items()}
                elif ftype == "corrupt_relay":
                    raw_map = payload.get("peer_tx_map", {})
                    self.corrupt_relay_to = {int(k): v for k, v in raw_map.items()}
                elif ftype == "drop_relay":
                    self.drop_relay_peers = {int(x) for x in payload.get("peers", [])}
                return {"ok": True, "node_id": self.node_id}

        if path == "/naive_deliver":
            if not verify_envelope(payload):
                return {"ok": False, "error": "invalid_signature"}
            tx = payload["payload"]["data"].get("tx")
            with self.lock:
                res = self.ledger.apply_transfer(tx)
                return {
                    "ok": res.get("ok", False),
                    "node_id": self.node_id,
                    "result": res,
                    "balances": dict(self.ledger.balances),
                }

        if path == "/propose_naive":
            tx = payload.get("tx")
            with self.lock:
                eq_map = dict(self.equivocate_map) if self.equivocate_map else None

            def send_one(peer_id: int):
                chosen_tx = eq_map.get(peer_id, tx) if eq_map else tx
                env = wrap_message(self.node_id, "NAIVE_TX", {"tx": chosen_tx})
                if peer_id == self.node_id:
                    return self.handle("/naive_deliver", env)
                return send_bft_rpc(peer_id, "/naive_deliver", env)

            with ThreadPoolExecutor(max_workers=4) as ex:
                results = {nid: ex.submit(send_one, nid).result() for nid in BFT_NODES}
            return {"ok": True, "proposer": self.node_id, "results": results}

        if path == "/om1_direct":
            if not verify_envelope(payload):
                return {"ok": False, "error": "invalid_signature"}
            sender_id = int(payload["payload"]["sender_id"])
            tx = payload["payload"]["data"].get("tx")
            tx_id = tx.get("tx_id") if isinstance(tx, dict) else None
            if not tx_id:
                return {"ok": False, "error": "missing_tx_id"}

            with self.lock:
                r = self._get_round(tx_id)
                r["proposer_id"] = sender_id
                r["direct"][sender_id] = tx
                corrupt_map = dict(self.corrupt_relay_to) if self.corrupt_relay_to else None
                dropped = set(self.drop_relay_peers)

            def relay_one(target_id: int):
                if target_id == self.node_id or target_id in dropped:
                    return None
                relay_tx = corrupt_map.get(target_id, tx) if corrupt_map else tx
                env = wrap_message(self.node_id, "OM1_RELAY", {"tx_id": tx_id, "tx": relay_tx})
                return send_bft_rpc(target_id, "/om1_relay", env)

            with ThreadPoolExecutor(max_workers=4) as ex:
                futs = [ex.submit(relay_one, nid) for nid in BFT_NODES]
                for f in futs:
                    f.result()

            with self.lock:
                return self._finalize(tx_id, require_all=False)

        if path == "/om1_relay":
            if not verify_envelope(payload):
                return {"ok": False, "error": "invalid_signature"}
            relay_from = int(payload["payload"]["sender_id"])
            data = payload["payload"]["data"]
            tx_id = data.get("tx_id")
            tx = data.get("tx")
            if not tx_id:
                return {"ok": False, "error": "missing_tx_id"}

            with self.lock:
                r = self._get_round(tx_id)
                r["relayed"][relay_from] = tx
                return self._finalize(tx_id, require_all=False)

        if path == "/om1_finalize":
            tx_id = payload.get("tx_id")
            with self.lock:
                return self._finalize(tx_id, require_all=True)

        if path == "/propose_om1":
            tx = payload.get("tx")
            tx_id = tx.get("tx_id") if isinstance(tx, dict) else None
            if not tx_id:
                return {"ok": False, "error": "missing_tx_id"}

            with self.lock:
                eq_map = dict(self.equivocate_map) if self.equivocate_map else None

            def send_direct(peer_id: int):
                chosen_tx = eq_map.get(peer_id, tx) if eq_map else tx
                env = wrap_message(self.node_id, "OM1_DIRECT", {"tx": chosen_tx})
                if peer_id == self.node_id:
                    return self.handle("/om1_direct", env)
                return send_bft_rpc(peer_id, "/om1_direct", env)

            with ThreadPoolExecutor(max_workers=4) as ex:
                futs = {nid: ex.submit(send_direct, nid) for nid in BFT_NODES}
                direct_res = {nid: f.result() for nid, f in futs.items()}

            time.sleep(0.5)
            final_states = {}
            for nid in BFT_NODES:
                if nid == self.node_id:
                    with self.lock:
                        final_states[nid] = self._finalize(tx_id, require_all=True)
                else:
                    send_bft_rpc(nid, "/om1_finalize", {"tx_id": tx_id})
                    final_states[nid] = send_bft_rpc(nid, "/state", {})

            return {
                "ok": True,
                "tx_id": tx_id,
                "direct_responses": direct_res,
                "node_states": final_states,
            }

        return {"ok": False, "error": "unknown_path"}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--mode", type=str, default="om1", choices=["naive", "om1"])
    args = ap.parse_args()
    node = OM1Node(args.id, mode=args.mode)
    cfg = BFT_NODES[args.id]
    BFTRPCServer(cfg["ip"], cfg["port"], node.handle).start()
    while True:
        time.sleep(1)
