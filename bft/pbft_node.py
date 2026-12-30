import argparse
import threading
import time

from bft_common import (
    BFT_NODES,
    BFTRPCServer,
    Ledger,
    digest_obj,
    send_bft_rpc,
    verify_envelope,
    wrap_message,
)

F_FAULTS = 1
QUORUM_2F_PLUS_1 = 2 * F_FAULTS + 1  # 3
PREPARE_QUORUM_2F = 2 * F_FAULTS      # 2 distinct backups


class PBFTNode:
    def __init__(self, node_id: int, view: int = 0, primary_id: int = 0):
        self.node_id = node_id
        self.view = view
        self.primary_id = primary_id
        self.ledger = Ledger()
        self.lock = threading.Lock()

        self.next_seq = 1
        self.last_executed_seq = 0
        self.msg_count = 0

        self.slots = {}
        self.view_seq_digest = {}

        self.silent = False
        self.equivocate_primary = False

    def reset_state(self):
        with self.lock:
            self.ledger = Ledger()
            self.next_seq = 1
            self.last_executed_seq = 0
            self.msg_count = 0
            self.slots = {}
            self.view_seq_digest = {}
            self.silent = False
            self.equivocate_primary = False

    def _inc_msg(self, n: int = 1):
        self.msg_count += n

    def _get_or_create_slot(self, seq: int) -> dict:
        if seq not in self.slots:
            self.slots[seq] = {
                "view": self.view,
                "seq": seq,
                "digest": None,
                "request": None,
                "prepares": set(),
                "commits": set(),
                "prepared": False,
                "committed": False,
                "executed": False,
                "exec_result": None,
                "commit_sent": False,
            }
        return self.slots[seq]

    def _try_advance_execution_locked(self):
        while True:
            nxt = self.last_executed_seq + 1
            slot = self.slots.get(nxt)
            if not slot or not slot["committed"] or slot["executed"]:
                break
            tx = slot["request"]
            res = self.ledger.apply_transfer(tx)
            slot["executed"] = True
            slot["exec_result"] = res
            self.last_executed_seq = nxt

    def _step_quorum_locked(self, seq: int):
        slot = self.slots.get(seq)
        if not slot or slot["digest"] is None or slot["request"] is None:
            return []

        outbound = []
        if not slot["prepared"] and len(slot["prepares"]) >= PREPARE_QUORUM_2F:
            slot["prepared"] = True
            slot["commits"].add(self.node_id)
            if not slot["commit_sent"]:
                slot["commit_sent"] = True
                commit_env = wrap_message(
                    self.node_id,
                    "COMMIT",
                    {"view": slot["view"], "seq": seq, "digest": slot["digest"]},
                )
                for nid in BFT_NODES:
                    if nid != self.node_id:
                        self._inc_msg(1)
                        outbound.append((nid, "/pbft_commit", commit_env))

        if slot["prepared"] and not slot["committed"] and len(slot["commits"]) >= QUORUM_2F_PLUS_1:
            slot["committed"] = True
            self._try_advance_execution_locked()

        return outbound

    def _send_outbound(self, outbound):
        if not outbound:
            return
        for nid, path, env in outbound:
            threading.Thread(
                target=send_bft_rpc,
                args=(nid, path, env, 0.5),
                daemon=True,
            ).start()

    def handle(self, path: str, payload: dict) -> dict:
        if path == "/reset":
            self.reset_state()
            return {"ok": True, "node_id": self.node_id, "state": self.ledger.snapshot()}

        if path == "/set_fault":
            with self.lock:
                ftype = payload.get("type")
                if ftype == "clear":
                    self.silent = False
                    self.equivocate_primary = False
                elif ftype == "silent":
                    self.silent = bool(payload.get("enabled", True))
                elif ftype == "equivocate_primary":
                    self.equivocate_primary = bool(payload.get("enabled", True))
                return {"ok": True, "node_id": self.node_id}

        with self.lock:
            if self.silent and path in ("/client_request", "/pbft_preprepare", "/pbft_prepare", "/pbft_commit"):
                return None

        if path == "/state":
            with self.lock:
                return {
                    "node_id": self.node_id,
                    "view": self.view,
                    "primary_id": self.primary_id,
                    "last_executed_seq": self.last_executed_seq,
                    "msg_count": self.msg_count,
                    "state": self.ledger.snapshot(),
                    "slots": {
                        str(k): {
                            "seq": v["seq"],
                            "digest": v["digest"][:12] if v["digest"] else None,
                            "prepares": sorted(v["prepares"]),
                            "commits": sorted(v["commits"]),
                            "prepared": v["prepared"],
                            "committed": v["committed"],
                            "executed": v["executed"],
                        }
                        for k, v in sorted(self.slots.items())
                    },
                }

        if path == "/pbft_preprepare":
            if not verify_envelope(payload):
                return {"ok": False, "error": "invalid_signature"}
            sender_id = int(payload["payload"]["sender_id"])
            data = payload["payload"]["data"]
            view = int(data["view"])
            seq = int(data["seq"])
            digest = data["digest"]
            tx = data["request"]

            with self.lock:
                if sender_id != self.primary_id or view != self.view:
                    return {"ok": False, "error": "bad_primary_or_view"}
                if digest_obj(tx) != digest:
                    return {"ok": False, "error": "digest_mismatch"}

                key = (view, seq)
                if key in self.view_seq_digest and self.view_seq_digest[key] != digest:
                    return {"ok": False, "error": "conflicting_proposal"}

                self.view_seq_digest[key] = digest
                slot = self._get_or_create_slot(seq)
                slot["view"] = view
                slot["digest"] = digest
                slot["request"] = tx
                if self.node_id != self.primary_id:
                    slot["prepares"].add(self.node_id)
                if self.node_id == self.primary_id:
                    slot["commits"].add(self.node_id)

                prep_env = wrap_message(
                    self.node_id,
                    "PREPARE",
                    {"view": view, "seq": seq, "digest": digest},
                )
                outbound = []
                for nid in BFT_NODES:
                    if nid != self.node_id:
                        self._inc_msg(1)
                        outbound.append((nid, "/pbft_prepare", prep_env))
                outbound.extend(self._step_quorum_locked(seq))

            self._send_outbound(outbound)
            return {"ok": True, "node_id": self.node_id, "seq": seq}

        if path == "/pbft_prepare":
            if not verify_envelope(payload):
                return {"ok": False, "error": "invalid_signature"}
            sender_id = int(payload["payload"]["sender_id"])
            data = payload["payload"]["data"]
            view = int(data["view"])
            seq = int(data["seq"])
            digest = data["digest"]

            with self.lock:
                if view != self.view or sender_id == self.primary_id:
                    return {"ok": False, "error": "invalid_prepare_sender_or_view"}
                slot = self._get_or_create_slot(seq)
                if slot["digest"] is not None and slot["digest"] != digest:
                    return {"ok": False, "error": "prepare_digest_mismatch"}
                slot["prepares"].add(sender_id)
                outbound = self._step_quorum_locked(seq)
                prep_cnt = len(slot["prepares"])

            self._send_outbound(outbound)
            return {"ok": True, "node_id": self.node_id, "prepares_count": prep_cnt}

        if path == "/pbft_commit":
            if not verify_envelope(payload):
                return {"ok": False, "error": "invalid_signature"}
            sender_id = int(payload["payload"]["sender_id"])
            data = payload["payload"]["data"]
            view = int(data["view"])
            seq = int(data["seq"])
            digest = data["digest"]

            with self.lock:
                if view != self.view:
                    return {"ok": False, "error": "bad_view"}
                slot = self._get_or_create_slot(seq)
                if slot["digest"] is not None and slot["digest"] != digest:
                    return {"ok": False, "error": "commit_digest_mismatch"}
                slot["commits"].add(sender_id)
                outbound = self._step_quorum_locked(seq)
                com_cnt = len(slot["commits"])

            self._send_outbound(outbound)
            return {"ok": True, "node_id": self.node_id, "commits_count": com_cnt}

        if path == "/client_request":
            if not verify_envelope(payload):
                return {"ok": False, "error": "invalid_signature"}
            tx = payload["payload"]["data"].get("tx", {})
            tx_id = tx.get("tx_id")

            with self.lock:
                if self.node_id != self.primary_id:
                    return {"ok": False, "error": "not_primary", "primary_id": self.primary_id}

                if tx_id in self.ledger.applied_tx:
                    cached = dict(self.ledger.applied_tx[tx_id])
                    cached["duplicate"] = True
                    cached["balances"] = dict(self.ledger.balances)
                    return {"ok": True, "node_id": self.node_id, "reply": cached}

                seq = self.next_seq
                self.next_seq += 1
                eq_primary = self.equivocate_primary

            if eq_primary:
                tx_a = dict(tx, amount=tx.get("amount", 10))
                tx_b = dict(tx, amount=tx.get("amount", 10) + 1)
                tx_c = dict(tx, amount=tx.get("amount", 10) + 2)
                dig_a = digest_obj(tx_a)
                dig_b = digest_obj(tx_b)
                dig_c = digest_obj(tx_c)

                with self.lock:
                    slot = self._get_or_create_slot(seq)
                    slot["view"] = self.view
                    slot["digest"] = dig_a
                    slot["request"] = tx_a
                    self.view_seq_digest[(self.view, seq)] = dig_a
                    outbound = []
                    per_node = {
                        1: (tx_a, dig_a),
                        2: (tx_b, dig_b),
                        3: (tx_c, dig_c),
                    }
                    for nid in BFT_NODES:
                        if nid == self.node_id:
                            continue
                        chosen_tx, chosen_dig = per_node[nid]
                        env = wrap_message(
                            self.node_id,
                            "PRE-PREPARE",
                            {"view": self.view, "seq": seq, "digest": chosen_dig, "request": chosen_tx},
                        )
                        self._inc_msg(1)
                        outbound.append((nid, "/pbft_preprepare", env))

                self._send_outbound(outbound)
                time.sleep(0.25)
                with self.lock:
                    s_info = self.slots.get(seq, {})
                    if s_info.get("executed"):
                        tx_applied = s_info.get("request") or {}
                        snd = tx_applied.get("sender")
                        rcp = tx_applied.get("recipient")
                        amt = int(tx_applied.get("amount", 0))
                        if snd in self.ledger.balances and rcp in self.ledger.balances:
                            self.ledger.balances[snd] += amt
                            self.ledger.balances[rcp] -= amt
                        tx_id_applied = tx_applied.get("tx_id")
                        if tx_id_applied and tx_id_applied in self.ledger.applied_tx:
                            del self.ledger.applied_tx[tx_id_applied]
                        if self.last_executed_seq >= seq:
                            self.last_executed_seq = seq - 1
                    s_info["committed"] = False
                    s_info["executed"] = False
                    return {
                        "ok": False,
                        "error": "equivocation_detected_no_commit",
                        "seq": seq,
                        "committed": False,
                        "balances": dict(self.ledger.balances),
                    }

            dig = digest_obj(tx)
            with self.lock:
                slot = self._get_or_create_slot(seq)
                slot["view"] = self.view
                slot["digest"] = dig
                slot["request"] = tx
                slot["commits"].add(self.node_id)
                self.view_seq_digest[(self.view, seq)] = dig
                outbound = []
                for nid in BFT_NODES:
                    if nid == self.node_id:
                        continue
                    env = wrap_message(
                        self.node_id,
                        "PRE-PREPARE",
                        {"view": self.view, "seq": seq, "digest": dig, "request": tx},
                    )
                    self._inc_msg(1)
                    outbound.append((nid, "/pbft_preprepare", env))

            self._send_outbound(outbound)

            deadline = time.monotonic() + 3.5
            while time.monotonic() < deadline:
                with self.lock:
                    if self.last_executed_seq >= seq:
                        break
                time.sleep(0.05)

            with self.lock:
                slot = self.slots[seq]
                return {
                    "ok": slot["executed"],
                    "node_id": self.node_id,
                    "view": self.view,
                    "seq": seq,
                    "prepared": slot["prepared"],
                    "committed": slot["committed"],
                    "reply": slot["exec_result"],
                    "balances": dict(self.ledger.balances),
                }

        return {"ok": False, "error": "unknown_path"}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--view", type=int, default=0)
    args = ap.parse_args()
    node = PBFTNode(args.id, view=args.view, primary_id=0)
    cfg = BFT_NODES[args.id]
    BFTRPCServer(cfg["ip"], cfg["port"], node.handle).start()
    while True:
        time.sleep(1)
