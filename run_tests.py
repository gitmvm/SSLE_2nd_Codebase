#!/usr/bin/env python3
import json
import pathlib
import subprocess
import time
TEST_PACE_SEC = 7.0
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

NODES = {
    0: {"name": "node0", "region": "europe", "ip": "10.255.255.30", "port": 5000},
    1: {"name": "node1", "region": "africa", "ip": "10.255.255.31", "port": 5000},
    2: {"name": "node2", "region": "asia", "ip": "10.255.255.32", "port": 5000},
    3: {"name": "node3", "region": "north_america", "ip": "10.255.255.33", "port": 5000},
    4: {"name": "node4", "region": "south_america", "ip": "10.255.255.34", "port": 5000},
}

CODE_DIR = pathlib.Path.home() / "ssle-consensus"


def run_cmd(cmd, check=True):
    return subprocess.run(cmd, check=check, text=True, capture_output=True)


def send_rpc(node_id, path, payload, timeout=3.0):
    node = NODES[node_id]
    url = f"http://{node['ip']}:{node['port']}{path}"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def start_node_process(node_id, leader_id=0):
    info = NODES[node_id]
    name = info["name"]
    ip = info["ip"]
    wait_ip_cmd = (
        "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
        "for _ in $(seq 1 40); do "
        f"ip -4 -o addr show | grep -q \"{ip}/\" && break; "
        "sleep 0.25; "
        "done"
    )
    run_cmd(["incus", "exec", name, "--", "/bin/sh", "-c", wait_ip_cmd], check=False)
    run_cmd(["incus", "exec", name, "--", "mkdir", "-p", "/opt/consensus"])
    for py_file in CODE_DIR.glob("*.py"):
        run_cmd(["incus", "file", "push", str(py_file), f"{name}/opt/consensus/{py_file.name}"])

    kill_script = (
        "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
        "for d in /proc/[0-9]*; do "
        "pid=${d#/proc/}; "
        "[ \"$pid\" = \"$$\" ] && continue; "
        "if grep -qa \"multi_paxos.py\" \"$d/cmdline\" 2>/dev/null; then "
        "kill -9 \"$pid\" 2>/dev/null || true; "
        "fi; "
        "done"
    )
    run_cmd(["incus", "exec", name, "--", "/bin/sh", "-c", kill_script], check=False)

    cmd_str = (
        "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
        f"nohup python3 /opt/consensus/multi_paxos.py --id {node_id} --leader {leader_id} >/tmp/mpaxos.log 2>&1 &"
    )
    run_cmd(["incus", "exec", name, "--", "/bin/sh", "-c", cmd_str])


def wait_for_node(node_id, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st = send_rpc(node_id, "/state", {}, timeout=0.5)
        if st and "balances" in st:
            return st
        time.sleep(0.25)
    raise RuntimeError(f"node{node_id} did not become ready within {timeout}s")


def ensure_cluster_fresh():
    print("[Setup] Ensuring node0-node4 are running and starting fresh Multi-Paxos processes...")
    kill_script = (
        "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
        "for d in /proc/[0-9]*; do "
        "pid=${d#/proc/}; "
        "[ \"$pid\" = \"$$\" ] && continue; "
        "if grep -qa \"multi_paxos.py\" \"$d/cmdline\" 2>/dev/null; then "
        "kill -9 \"$pid\" 2>/dev/null || true; "
        "fi; "
        "done"
    )
    for nid, info in NODES.items():
        name = info["name"]
        ip = info["ip"]
        res = run_cmd(["incus", "info", name], check=False)
        if "Status: STOPPED" in res.stdout:
            run_cmd(["incus", "start", name])
        wait_ip_cmd = (
            "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
            "for _ in $(seq 1 40); do "
            f"ip -4 -o addr show | grep -q \"{ip}/\" && break; "
            "sleep 0.25; "
            "done"
        )
        run_cmd(["incus", "exec", name, "--", "/bin/sh", "-c", wait_ip_cmd], check=False)
        run_cmd(["incus", "exec", name, "--", "mkdir", "-p", "/opt/consensus"])
        for py_file in CODE_DIR.glob("*.py"):
            run_cmd(["incus", "file", "push", str(py_file), f"{name}/opt/consensus/{py_file.name}"])
        run_cmd(["incus", "exec", name, "--", "/bin/sh", "-c", kill_script], check=False)

    for nid, info in NODES.items():
        name = info["name"]
        cmd_str = (
            "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
            f"nohup python3 /opt/consensus/multi_paxos.py --id {nid} --leader 0 >/tmp/mpaxos.log 2>&1 &"
        )
        run_cmd(["incus", "exec", name, "--", "/bin/sh", "-c", cmd_str])

    for nid in NODES:
        wait_for_node(nid)
    print("[Setup] All 5 nodes are up and responding on :5000.")


def run_all_tests():
    ensure_cluster_fresh()

    # T1: Deposit EUR 20 into europe -> 120
    r1 = send_rpc(0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "europe", "amount": 20}, timeout=6.0)
    assert r1 and r1.get("ok") and r1["balances"]["europe"] == 120.0, f"T1 failed: {r1}"
    print("[PASS] T1: Deposit EUR 20 into europe -> 120.0")
    print("  [Explanation] Credited EUR 20 to europe through Multi-Paxos replication; balance moved from 100.0 to 120.0.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # T2: Withdraw EUR 10 from asia -> 90
    r2 = send_rpc(1, "/request", {"req_id": str(uuid.uuid4()), "op": "withdraw", "account": "asia", "amount": 10}, timeout=6.0)
    assert r2 and r2.get("ok") and r2["balances"]["asia"] == 90.0, f"T2 failed: {r2}"
    print("[PASS] T2: Withdraw EUR 10 from asia -> 90.0")
    print("  [Explanation] Debited EUR 10 from asia through consensus; balance moved from 100.0 to 90.0.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # T3: Withdraw EUR 200 from north_america -> rejected, remains 100
    r3 = send_rpc(2, "/request", {"req_id": str(uuid.uuid4()), "op": "withdraw", "account": "north_america", "amount": 200}, timeout=6.0)
    assert r3 and not r3.get("ok") and r3["balances"]["north_america"] == 100.0, f"T3 failed: {r3}"
    print("[PASS] T3: Overdraft withdrawal rejected -> north_america remains 100.0")
    print("  [Explanation] Rejected withdrawal exceeding north_america balance; balance remained 100.0.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # T4: Transfer EUR 30 from europe (120 -> 90) to asia (90 -> 120)
    r4 = send_rpc(3, "/request", {"req_id": str(uuid.uuid4()), "op": "transfer", "source": "europe", "destination": "asia", "amount": 30}, timeout=6.0)
    assert r4 and r4.get("ok") and r4["balances"]["europe"] == 90.0 and r4["balances"]["asia"] == 120.0, f"T4 failed: {r4}"
    print("[PASS] T4: Transfer EUR 30 europe -> asia (90.0 / 120.0)")
    print("  [Explanation] Committed atomic transfer of EUR 30 from europe to asia; balances reached 90.0 and 120.0.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # T5: Transfer more than available -> rejected, neither balance changes
    r5 = send_rpc(4, "/request", {"req_id": str(uuid.uuid4()), "op": "transfer", "source": "europe", "destination": "asia", "amount": 500}, timeout=6.0)
    assert r5 and not r5.get("ok") and r5["balances"]["europe"] == 90.0 and r5["balances"]["asia"] == 120.0, f"T5 failed: {r5}"
    print("[PASS] T5: Overdraft transfer rejected atomically")
    print("  [Explanation] Rejected transfer exceeding available funds atomically; balances stayed unchanged.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # T6: Stop node4, commit deposit (+10 to europe -> 100), restart node4 & process, verify catch-up
    print("  [Test CMD] Stop node4 (fault injection T6)", flush=True)
    run_cmd(["incus", "stop", "node4"])
    r6 = send_rpc(0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "europe", "amount": 10}, timeout=6.0)
    assert r6 and r6.get("ok") and r6["balances"]["europe"] == 100.0, f"T6 commit failed: {r6}"
    print("  [Test CMD] Start node4 & wait catch-up (T6)", flush=True)
    run_cmd(["incus", "start", "node4"])
    start_node_process(4, leader_id=0)
    st6 = wait_for_node(4)
    assert st6["balances"]["europe"] == 100.0, f"T6 catch-up failed: {st6}"
    print("[PASS] T6: node4 restarted and caught up -> europe = 100.0")
    print("  [Explanation] Restarted node4 and replayed missing log entries so it caught up to europe = 100.0.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # T7: Stop two nodes (node3, node4) -> 3 nodes remain, commit (+5 to europe -> 105) succeeds
    print("  [Test CMD] Stop node3 & node4 (3-node quorum T7)", flush=True)
    run_cmd(["incus", "stop", "node3"])
    run_cmd(["incus", "stop", "node4"])
    r7 = send_rpc(0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "europe", "amount": 5}, timeout=6.0)
    assert r7 and r7.get("ok") and r7["balances"]["europe"] == 105.0, f"T7 failed: {r7}"
    print("[PASS] T7: 3-node quorum survived 2 node failures -> europe = 105.0")
    print("  [Explanation] Kept committing with 3 of 5 nodes active after stopping node3 and node4 (europe = 105.0).", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # T8: Stop third node (node2) -> only 2 nodes remain, commit fails safely
    print("  [Test CMD] Stop node2 to lose quorum (T8)", flush=True)
    run_cmd(["incus", "stop", "node2"])
    r8 = send_rpc(0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "europe", "amount": 50}, timeout=6.0)
    assert r8 is None or not r8.get("ok"), f"T8 should fail without quorum: {r8}"
    st8 = send_rpc(0, "/state", {})
    assert st8 and st8["balances"]["europe"] == 105.0, f"T8 corrupted balance: {st8}"
    print("[PASS] T8: Commit blocked without quorum; europe remained 105.0")
    print("  [Explanation] Blocked new commit once active nodes dropped below quorum (europe stayed 105.0).", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    print("  [Test CMD] Restore node2-node4 quorum before T9", flush=True)
    for nid in (2, 3, 4):
        res = subprocess.run(["incus", "start", f"node{nid}"], text=True, capture_output=True)
        err_msg = (res.stderr or res.stdout or "").strip()
        if res.returncode != 0 and "already running" not in err_msg.lower():
            raise RuntimeError(f"Failed starting node{nid}: {err_msg}")
        start_node_process(nid, leader_id=0)
    for nid in (2, 3, 4):
        wait_for_node(nid)
    # T9: Two concurrent deposits into africa (100 + 15 + 25 = 140)
    with ThreadPoolExecutor(max_workers=2) as ex:
        f1 = ex.submit(send_rpc, 0, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "africa", "amount": 15})
        f2 = ex.submit(send_rpc, 2, "/request", {"req_id": str(uuid.uuid4()), "op": "deposit", "account": "africa", "amount": 25})
        a, b = f1.result(), f2.result()
    assert a and a.get("ok") and b and b.get("ok"), f"T9 failed: {a}, {b}"
    deadline = time.monotonic() + 5.0
    st9 = None
    while time.monotonic() < deadline:
        st9 = send_rpc(1, "/state", {})
        if st9 and st9.get("balances", {}).get("africa") == 140.0:
            break
        time.sleep(0.1)
    st0_dbg = send_rpc(0, "/state", {})
    assert st9 and st9.get("balances", {}).get("africa") == 140.0, f"T9 balance mismatch: a={a}, b={b}, node1={st9}, node0={st0_dbg}"
    print("[PASS] T9: Concurrent deposits committed -> africa = 140.0")
    print("  [Explanation] Ordered concurrent deposits via consensus so africa reached 140.0 with zero lost updates.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # T10: Same transfer twice with identical req_id -> applied once
    dup_id = str(uuid.uuid4())
    t10_1 = send_rpc(0, "/request", {"req_id": dup_id, "op": "transfer", "source": "south_america", "destination": "north_america", "amount": 20}, timeout=6.0)
    t10_2 = send_rpc(0, "/request", {"req_id": dup_id, "op": "transfer", "source": "south_america", "destination": "north_america", "amount": 20}, timeout=6.0)
    assert t10_1 and t10_2 and t10_1["balances"]["south_america"] == 80.0 and t10_2["balances"]["south_america"] == 80.0, f"T10 failed: {t10_2}"
    print("[PASS] T10: Duplicate transfer deduplicated -> south_america = 80.0")
    print("  [Explanation] Deduplicated replayed transfer by request ID so south_america debited once to 80.0.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    # Restore stopped containers and processes
    for nid in [2, 3, 4]:
        res = subprocess.run(["incus", "start", NODES[nid]["name"]], text=True, capture_output=True)
        err_msg = (res.stderr or res.stdout or "").strip()
        if res.returncode != 0 and "already running" not in err_msg.lower():
            raise RuntimeError(f"Failed starting {NODES[nid]['name']}: {err_msg}")
        start_node_process(nid, leader_id=0)
    for nid in [2, 3, 4]:
        wait_for_node(nid)
    print("=== ALL TESTS T1-T10 PASSED ===")


if __name__ == "__main__":
    run_all_tests()
