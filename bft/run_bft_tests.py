import pathlib
import subprocess
import time
TEST_PACE_SEC = 7.0
import uuid

from bft_common import BFT_NODES, send_bft_rpc, wrap_message

BFT_DIR = pathlib.Path(__file__).resolve().parent


def run_cmd(cmd, check=True):
    return subprocess.run(cmd, check=check, text=True, capture_output=True)


def kill_bft_processes():
    kill_script = (
        "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
        "for d in /proc/[0-9]*; do "
        "pid=${d#/proc/}; "
        "[ \"$pid\" = \"$$\" ] && continue; "
        "if grep -qaE \"om1_node\\.py|pbft_node\\.py|multi_paxos\\.py|single_paxos\\.py\" \"$d/cmdline\" 2>/dev/null; then "
        "kill -9 \"$pid\" 2>/dev/null || true; "
        "fi; "
        "done"
    )
    for nid, info in BFT_NODES.items():
        name, ip = info["name"], info["ip"]
        res = run_cmd(["incus", "info", name], check=False)
        if "Status: STOPPED" in res.stdout:
            run_cmd(["incus", "start", name])
        wait_ip = (
            "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
            "for _ in $(seq 1 40); do "
            f"ip -4 -o addr show | grep -q \"{ip}/\" && break; "
            "sleep 0.25; "
            "done"
        )
        run_cmd(["incus", "exec", name, "--", "/bin/sh", "-c", wait_ip], check=False)
        run_cmd(["incus", "exec", name, "--", "mkdir", "-p", "/opt/consensus/bft"])
        for py_file in BFT_DIR.glob("*.py"):
            run_cmd(["incus", "file", "push", str(py_file), f"{name}/opt/consensus/bft/{py_file.name}"])
        run_cmd(["incus", "exec", name, "--", "/bin/sh", "-c", kill_script], check=False)


def start_cluster(script_name: str, extra_args: str = ""):
    kill_bft_processes()
    for nid, info in BFT_NODES.items():
        name = info["name"]
        cmd = (
            "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
            f"nohup python3 /opt/consensus/bft/{script_name} --id {nid} {extra_args} >/tmp/{script_name}.log 2>&1 &"
        )
        run_cmd(["incus", "exec", name, "--", "/bin/sh", "-c", cmd])

    for nid in BFT_NODES:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            st = send_bft_rpc(nid, "/state", {}, timeout=0.5)
            if st and "state" in st:
                break
            time.sleep(0.2)
        else:
            raise RuntimeError(f"node{nid} did not respond on /state")


def collect_balances():
    out = {}
    for nid in BFT_NODES:
        st = send_bft_rpc(nid, "/state", {}, timeout=1.0)
        out[nid] = st["state"]["balances"] if st and "state" in st else None
    return out


def test_vulnerable_baseline():
    print("\n--- [1] Vulnerable Baseline (Equivocation Divergence) ---")
    start_cluster("om1_node.py", "--mode naive")
    tx_id = f"naive-eq-{uuid.uuid4().hex[:8]}"
    # node0 sends 10 to node1 and 20 to node2 for the same tx_id
    send_bft_rpc(0, "/set_fault", {
        "type": "equivocate",
        "peer_tx_map": {
            "1": {"tx_id": tx_id, "sender": "alice", "recipient": "bob", "amount": 10},
            "2": {"tx_id": tx_id, "sender": "alice", "recipient": "bob", "amount": 20},
        },
    })
    t0 = time.monotonic()
    send_bft_rpc(0, "/propose_naive", {
        "tx": {"tx_id": tx_id, "sender": "alice", "recipient": "bob", "amount": 10}
    })
    dt = (time.monotonic() - t0) * 1000
    bals = collect_balances()
    print(f"Latency: {dt:.1f} ms")
    for nid, b in bals.items():
        print(f"  node{nid} balances: {b}")
    assert bals[1]["bob"] == 110 and bals[2]["bob"] == 120, "Expected diverged ledgers in naive mode"
    print("[PASS] Vulnerable baseline demonstrated ledger divergence under equivocation.")
    print("  [Explanation] Conflicting messages from an equivocating leader caused replicas to diverge without BFT agreement.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)


def test_om1():
    print("\n--- [2] OM(1) Oral Messages (Faulty Peer & Equivocating Proposer) ---")
    start_cluster("om1_node.py", "--mode om1")

    # 2a: Honest proposer + faulty peer node3 corrupting relay to 99
    tx_ok = f"om1-ok-{uuid.uuid4().hex[:8]}"
    send_bft_rpc(3, "/set_fault", {
        "type": "corrupt_relay",
        "peer_tx_map": {
            "1": {"tx_id": tx_ok, "sender": "alice", "recipient": "bob", "amount": 99},
            "2": {"tx_id": tx_ok, "sender": "alice", "recipient": "bob", "amount": 99},
        },
    })
    t0 = time.monotonic()
    send_bft_rpc(0, "/propose_om1", {
        "tx": {"tx_id": tx_ok, "sender": "alice", "recipient": "bob", "amount": 15}
    })
    dt_ok = (time.monotonic() - t0) * 1000
    bals_ok = collect_balances()
    for i in (0, 1, 2):
        assert bals_ok[i]["bob"] == 115, f"Expected 115 on node{i}, got {bals_ok[i]}"
    print(f"[PASS] 2a Honest proposer + faulty relay tolerated ({dt_ok:.1f} ms); bob={[bals_ok[i]['bob'] for i in (0,1,2)]}")
    print("  [Explanation] Majority relay agreement preserved validity (bob=115) despite node3 corrupting forwarded values.", flush=True)
    print("", flush=True)

    # Clear fault on node3 and test equivocating proposer node0 -> ABORT on all peers
    send_bft_rpc(3, "/set_fault", {"type": "clear"})
    tx_eq = f"om1-eq-{uuid.uuid4().hex[:8]}"
    send_bft_rpc(0, "/set_fault", {
        "type": "equivocate",
        "peer_tx_map": {
            "1": {"tx_id": tx_eq, "sender": "alice", "recipient": "carol", "amount": 10},
            "2": {"tx_id": tx_eq, "sender": "alice", "recipient": "carol", "amount": 20},
            "3": {"tx_id": tx_eq, "sender": "alice", "recipient": "carol", "amount": 30},
        },
    })
    t0 = time.monotonic()
    send_bft_rpc(0, "/propose_om1", {
        "tx": {"tx_id": tx_eq, "sender": "alice", "recipient": "carol", "amount": 10}
    })
    dt_eq = (time.monotonic() - t0) * 1000
    bals_eq = collect_balances()
    for i in (0, 1, 2, 3):
        assert bals_eq[i]["carol"] == 100, f"Expected ABORT (carol=100) on node{i}, got {bals_eq[i]}"
    carol_vals = {nid: b["carol"] for nid, b in bals_eq.items()}
    print(f"[PASS] 2b Equivocating proposer aborted across peers ({dt_eq:.1f} ms); carol={carol_vals}")
    print("  [Explanation] Conflicting leader proposals failed unanimous agreement and aborted cleanly (carol stayed 100).", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)


def test_pbft():
    print("\n--- [3] Fixed-View PBFT (Normal, Silent Backup, Equivocating Primary, Replay) ---")
    start_cluster("pbft_node.py", "--view 0")

    # 3a: Normal-case transfer
    tx1 = {"tx_id": f"pbft-1-{uuid.uuid4().hex[:8]}", "sender": "alice", "recipient": "bob", "amount": 25}
    t0 = time.monotonic()
    r1 = send_bft_rpc(0, "/client_request", wrap_message(99, "CLIENT_REQUEST", {"tx": tx1}), timeout=4.5)
    dt1 = (time.monotonic() - t0) * 1000
    assert r1 and r1.get("ok"), f"Normal PBFT failed: {r1}"
    bals1 = collect_balances()
    msgs1 = sum((send_bft_rpc(i, "/state", {}) or {}).get("msg_count", 0) for i in BFT_NODES)
    print(f"[PASS] 3a Normal PBFT commit ({dt1:.1f} ms, {msgs1} internal msgs); alice={bals1[0]['alice']}, bob={bals1[0]['bob']}")
    print("  [Explanation] Pre-prepare, prepare, and commit phases reached a 2f+1 quorum and updated balances.", flush=True)
    print("", flush=True)
    for i in BFT_NODES:
        assert bals1[i]["alice"] == 75 and bals1[i]["bob"] == 125

    # 3b: Replay same tx_id -> deduplicated
    r_dup = send_bft_rpc(0, "/client_request", wrap_message(99, "CLIENT_REQUEST", {"tx": tx1}), timeout=4.5)
    bals_dup = collect_balances()
    assert bals_dup[0]["alice"] == 75 and bals_dup[0]["bob"] == 125
    print("[PASS] 3b Replay deduplicated without double execution.")
    print("  [Explanation] Duplicate PBFT request was deduplicated so balances did not change a second time.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # 3c: Silent backup node3 -> quorum of 3 still commits
    send_bft_rpc(3, "/set_fault", {"type": "silent", "enabled": True})
    tx2 = {"tx_id": f"pbft-2-{uuid.uuid4().hex[:8]}", "sender": "alice", "recipient": "dave", "amount": 15}
    t0 = time.monotonic()
    r2 = send_bft_rpc(0, "/client_request", wrap_message(99, "CLIENT_REQUEST", {"tx": tx2}), timeout=4.5)
    dt2 = (time.monotonic() - t0) * 1000
    if not (r2 and r2.get("ok")):
        for nid in BFT_NODES:
            print("DEBUG state node", nid, send_bft_rpc(nid, "/state", {}, timeout=1.0))
        raise AssertionError(f"Silent backup test failed: {r2}")
    print(f"[PASS] 3c Silent backup tolerated ({dt2:.1f} ms); alice={r2['balances']['alice']}, dave={r2['balances']['dave']}")
    print("  [Explanation] Commit succeeded with 2f+1 matching votes despite a silent backup replica.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)
    send_bft_rpc(3, "/set_fault", {"type": "silent", "enabled": False})

    # 3d: Equivocating primary node0 -> no conflicting commit across replicas
    send_bft_rpc(0, "/set_fault", {"type": "equivocate_primary", "enabled": True})
    tx3 = {"tx_id": f"pbft-3-{uuid.uuid4().hex[:8]}", "sender": "bob", "recipient": "carol", "amount": 10}
    r3 = send_bft_rpc(0, "/client_request", wrap_message(99, "CLIENT_REQUEST", {"tx": tx3}), timeout=4.5)
    assert r3 and not r3.get("committed"), f"Expected no commit on equivocation: {r3}"
    bals3 = collect_balances()
    for i in BFT_NODES:
        assert bals3[i]["carol"] == 100, f"Conflicting state applied on node{i}: {bals3[i]}"
    print("[PASS] 3d Equivocating primary prevented conflicting commits (safety held; liveness stalled in fixed view).")
    print("  [Explanation] Conflicting primary proposals were prevented from committing simultaneously (safety preserved).", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)


def test_pbft_consensus_problems():
    print("\n--- [4] PBFT Consensus Edge Cases (Bad Signature, Stale View, Quorum Shortfall) ---")
    start_cluster("pbft_node.py", "--view 0")

    tx_bad_sig = {"tx_id": f"pbft-badsig-{uuid.uuid4().hex[:8]}", "sender": "alice", "recipient": "bob", "amount": 10}
    env_bad = wrap_message(99, "CLIENT_REQUEST", {"tx": tx_bad_sig})
    env_bad["sig"] = "0" * len(env_bad["sig"])
    r_bad = send_bft_rpc(0, "/client_request", env_bad, timeout=2.0)
    assert r_bad and r_bad.get("ok") is False and r_bad.get("error") == "invalid_signature", f"Unexpected response: {r_bad}"
    bals = collect_balances()
    for i in BFT_NODES:
        assert bals[i]["alice"] == 100 and bals[i]["bob"] == 100

    stale_pre = wrap_message(0, "PREPREPARE", {
        "view": 99,
        "seq": 99,
        "digest": "deadbeef",
        "request": {"tx_id": f"pbft-stale-{uuid.uuid4().hex[:8]}", "sender": "alice", "recipient": "carol", "amount": 5},
    })
    r_view = send_bft_rpc(1, "/pbft_preprepare", stale_pre, timeout=2.0)
    assert r_view and r_view.get("ok") is False and r_view.get("error") == "bad_primary_or_view", f"Unexpected view check: {r_view}"

    send_bft_rpc(2, "/set_fault", {"type": "silent", "enabled": True})
    send_bft_rpc(3, "/set_fault", {"type": "silent", "enabled": True})
    tx_no_q = {"tx_id": f"pbft-noq-{uuid.uuid4().hex[:8]}", "sender": "alice", "recipient": "dave", "amount": 20}
    r_noq = send_bft_rpc(0, "/client_request", wrap_message(99, "CLIENT_REQUEST", {"tx": tx_no_q}), timeout=2.0)
    assert not (r_noq and r_noq.get("committed")), f"Expected no commit without quorum: {r_noq}"

    send_bft_rpc(2, "/set_fault", {"type": "silent", "enabled": False})
    r_rec = send_bft_rpc(0, "/client_request", wrap_message(99, "CLIENT_REQUEST", {"tx": tx_no_q}), timeout=4.5)
    send_bft_rpc(3, "/set_fault", {"type": "silent", "enabled": False})
    assert r_rec and r_rec.get("prepared") and r_rec.get("committed"), f"Expected prepare & commit once quorum restored: {r_rec}"
    print("[PASS] 4a Invalid client signature rejected (error=invalid_signature; balances unchanged).")
    print("[PASS] 4b Stale view/primary PRE-PREPARE rejected (error=bad_primary_or_view).")
    print("[PASS] 4c Sub-quorum blocked commit; restored 2f+1 quorum then committed prepare & commit.")
    print("  [Explanation] Invalid signatures, stale views, and sub-quorum votes were rejected before commit.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)


if __name__ == "__main__":
    test_vulnerable_baseline()
    test_om1()
    test_pbft()
    test_pbft_consensus_problems()
    print("\n=== ALL BFT CHECKS COMPLETED ===")
