import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from network import send_rpc


def incus_op(action, name):
    subprocess.run(["incus", action, name], check=True)


def run_multi_paxos_tests():
    # T1: Deposit EUR 20 into europe -> 120
    r1 = send_rpc(0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "europe", "amount": 20})
    assert r1 and r1.get("ok") and r1["balances"]["europe"] == 120.0, f"T1 failed: {r1}"
    print("[PASS] T1")

    # T2: Withdraw EUR 10 from asia -> 90
    r2 = send_rpc(1, "/request", {"req_id": str(uuid.uuid4()), "op": "withdraw", "account": "asia", "amount": 10})
    assert r2 and r2.get("ok") and r2["balances"]["asia"] == 90.0, f"T2 failed: {r2}"
    print("[PASS] T2")

    # T3: Withdraw EUR 200 from north_america -> rejected, remains 100
    r3 = send_rpc(2, "/request", {"req_id": str(uuid.uuid4()), "op": "withdraw", "account": "north_america", "amount": 200})
    assert r3 and not r3.get("ok") and r3["balances"]["north_america"] == 100.0, f"T3 failed: {r3}"
    print("[PASS] T3")

    # T4: Transfer EUR 30 from europe (120 -> 90) to asia (90 -> 120)
    r4 = send_rpc(3, "/request", {"req_id": str(uuid.uuid4()), "op": "transfer", "source": "europe", "destination": "asia", "amount": 30})
    assert r4 and r4.get("ok") and r4["balances"]["europe"] == 90.0 and r4["balances"]["asia"] == 120.0, f"T4 failed: {r4}"
    print("[PASS] T4")

    # T5: Transfer more than available -> rejected, neither changes
    r5 = send_rpc(4, "/request", {"req_id": str(uuid.uuid4()), "op": "transfer", "source": "europe", "destination": "asia", "amount": 500})
    assert r5 and not r5.get("ok") and r5["balances"]["europe"] == 90.0 and r5["balances"]["asia"] == 120.0, f"T5 failed: {r5}"
    print("[PASS] T5")

    # T9: Two concurrent deposits into africa (100 + 15 + 25 = 140)
    with ThreadPoolExecutor(max_workers=2) as ex:
        f1 = ex.submit(send_rpc, 0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "africa", "amount": 15})
        f2 = ex.submit(send_rpc, 2, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "africa", "amount": 25})
        a, b = f1.result(), f2.result()
    assert a and a.get("ok") and b and b.get("ok"), f"T9 failed: {a}, {b}"
    st9 = send_rpc(1, "/state", {})
    assert st9["balances"]["africa"] == 140.0, f"T9 balance mismatch: {st9}"
    print("[PASS] T9")

    # T10: Same transfer twice with identical req_id -> applied once
    dup_id = str(uuid.uuid4())
    t10_1 = send_rpc(0, "/request", {"req_id": dup_id, "op": "transfer", "source": "south_america", "destination": "north_america", "amount": 20})
    t10_2 = send_rpc(0, "/request", {"req_id": dup_id, "op": "transfer", "source": "south_america", "destination": "north_america", "amount": 20})
    assert t10_1["balances"]["south_america"] == 80.0 and t10_2["balances"]["south_america"] == 80.0, f"T10 failed: {t10_2}"
    print("[PASS] T10")

    # T6: Stop node4, commit deposit, start node4 and verify catch-up
    incus_op("stop", "node4")
    r6 = send_rpc(0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "europe", "amount": 10})
    assert r6 and r6.get("ok") and r6["balances"]["europe"] == 100.0, f"T6 commit failed: {r6}"
    incus_op("start", "node4")
    time.sleep(2.5)
    st6 = send_rpc(4, "/state", {})
    assert st6 and st6["balances"]["europe"] == 100.0, f"T6 catch-up failed: {st6}"
    print("[PASS] T6")

    # T7: Stop two nodes (node3, node4) -> 3 nodes remain, commit succeeds
    incus_op("stop", "node3")
    incus_op("stop", "node4")
    r7 = send_rpc(0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "europe", "amount": 5})
    assert r7 and r7.get("ok") and r7["balances"]["europe"] == 105.0, f"T7 failed: {r7}"
    print("[PASS] T7")

    # T8: Stop third node (node2) -> only 2 nodes remain, commit fails safely
    incus_op("stop", "node2")
    r8 = send_rpc(0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "europe", "amount": 50}, timeout=2.0)
    assert r8 is None or not r8.get("ok"), f"T8 should fail without quorum: {r8}"
    st8 = send_rpc(0, "/state", {})
    assert st8["balances"]["europe"] == 105.0, f"T8 state changed: {st8}"
    print("[PASS] T8")

    # Restore stopped containers
    for c in ["node2", "node3", "node4"]:
        incus_op("start", c)
    print("All Multi-Paxos tests T1-T10 passed.")


if __name__ == "__main__":
    run_multi_paxos_tests()
