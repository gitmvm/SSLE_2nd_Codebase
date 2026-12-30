import argparse
import concurrent.futures
import subprocess
import time
TEST_PACE_SEC = 7.0
from pathlib import Path
from urllib.parse import urlparse

from mtd_rotator import MTDRotator, http_json

DEFAULT_PY_URL = "http://10.255.255.30:6001"
DEFAULT_C_URL = "http://10.255.255.31:6002"
DEFAULT_ALPINE_URL = "http://10.255.255.35:6003"


def _host_from_url(url: str) -> str:
    return (urlparse(url).hostname or "").strip()


def _find_incus_name_for_ip(ip: str) -> str | None:
    if not ip:
        return None
    res = subprocess.run(
        ["incus", "list", "--format", "csv", "-c", "n4"],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        return None
    for line in res.stdout.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 2 and ip in parts[1]:
            return parts[0]
    return None


def _wait_for_health(url: str, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        try:
            _, h = http_json("GET", f"{url}/health", timeout=1.5)
            if h.get("ok"):
                return h
        except Exception as exc:
            last_err = exc
        time.sleep(0.25)
    raise RuntimeError(f"Backend {url} did not become healthy within {timeout}s ({last_err})")


def deploy_and_restart_mtd_backends(
    py_url: str,
    alpine_url: str,
    c_url: str = DEFAULT_C_URL,
) -> None:
    mtd_dir = Path(__file__).resolve().parent
    py_stdlib_src = mtd_dir / "bank_py_stdlib.py"
    alt_lib_src = mtd_dir / "bank_alt_lib.py"

    py_ip = _host_from_url(py_url)
    py_node = _find_incus_name_for_ip(py_ip) or "node0"

    c_ip = _host_from_url(c_url)
    c_node = _find_incus_name_for_ip(c_ip) or "node1"

    alpine_ip = _host_from_url(alpine_url)
    alpine_node = _find_incus_name_for_ip(alpine_ip)

    print(f"[MTD Setup] Deploying bank_py_stdlib.py and restarting on {py_node} ({py_url})...")
    subprocess.run(["incus", "file", "push", str(py_stdlib_src), f"{py_node}/opt/consensus/mtd/bank_py_stdlib.py"], check=True)
    restart_py_cmd = (
        "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
        "for d in /proc/[0-9]*; do "
        "pid=${d#/proc/}; [ \"$pid\" = \"$$\" ] && continue; "
        "if grep -qa \"bank_py_stdlib.py\" \"$d/cmdline\" 2>/dev/null; then kill -9 \"$pid\" 2>/dev/null || true; fi; "
        "done; "
        "python3 -c 'import subprocess; f=open(\"/tmp/bank_py_stdlib.log\",\"ab\"); "
        "subprocess.Popen([\"python3\",\"-u\",\"/opt/consensus/mtd/bank_py_stdlib.py\",\"--port\",\"6001\",\"--variant\",\"py-debian\",\"--os\",\"debian\",\"--lib\",\"http.server\"], "
        "stdin=subprocess.DEVNULL,stdout=f,stderr=f,start_new_session=True)'"
    )
    subprocess.run(["incus", "exec", py_node, "--", "/bin/sh", "-c", restart_py_cmd], check=True)
    _wait_for_health(py_url)

    print(f"[MTD Setup] Ensuring bank_c is running on {c_node} ({c_url})...")
    start_c_cmd = (
        "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
        "if [ -x /opt/consensus/mtd/bank_c ]; then "
        "for d in /proc/[0-9]*; do "
        "pid=${d#/proc/}; [ \"$pid\" = \"$$\" ] && continue; "
        "if grep -qa \"/opt/consensus/mtd/bank_c\" \"$d/cmdline\" 2>/dev/null; then kill -9 \"$pid\" 2>/dev/null || true; fi; "
        "done; "
        "python3 -c 'import subprocess; f=open(\"/tmp/bank_c.log\",\"ab\"); "
        "subprocess.Popen([\"/opt/consensus/mtd/bank_c\",\"--port\",\"6002\"], "
        "stdin=subprocess.DEVNULL,stdout=f,stderr=f,start_new_session=True)'; "
        "fi"
    )
    subprocess.run(["incus", "exec", c_node, "--", "/bin/sh", "-c", start_c_cmd], check=False)
    _wait_for_health(c_url)

    if alpine_node:
        print(f"[MTD Setup] Deploying bank_alt_lib.py and restarting on {alpine_node} ({alpine_url})...")
        subprocess.run(["incus", "file", "push", str(alt_lib_src), f"{alpine_node}/opt/consensus/mtd/bank_alt_lib.py"], check=False)
        restart_alpine_cmd = (
            "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
            "for d in /proc/[0-9]*; do "
            "pid=${d#/proc/}; [ \"$pid\" = \"$$\" ] && continue; "
            "if grep -qa \"bank_alt_lib.py\" \"$d/cmdline\" 2>/dev/null; then kill -9 \"$pid\" 2>/dev/null || true; fi; "
            "done; "
            "if command -v python3 >/dev/null 2>&1; then "
            "python3 -c 'import subprocess; f=open(\"/tmp/bank_alt_lib.log\",\"ab\"); "
            "subprocess.Popen([\"python3\",\"-u\",\"/opt/consensus/mtd/bank_alt_lib.py\",\"--port\",\"6003\",\"--variant\",\"py-alpine\",\"--os\",\"alpine-3.24\",\"--lib\",\"asyncio.streams\"], "
            "stdin=subprocess.DEVNULL,stdout=f,stderr=f,start_new_session=True)'; "
            "fi"
        )
        subprocess.run(["incus", "exec", alpine_node, "--", "/bin/sh", "-c", restart_alpine_cmd], check=False)
        _wait_for_health(alpine_url)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-deploy", action="store_true", help="Skip pushing code and restarting MTD services")
    args = ap.parse_args()

    if not args.skip_deploy:
        deploy_and_restart_mtd_backends(DEFAULT_PY_URL, DEFAULT_ALPINE_URL, DEFAULT_C_URL)

    backends = [
        {"name": "py-debian", "url": DEFAULT_PY_URL},
        {"name": "c-debian", "url": DEFAULT_C_URL},
        {"name": "py-alpine", "url": DEFAULT_ALPINE_URL},
    ]

    print("--- [1] Health Check Across Diverse Variants ---")
    print("  [Test CMD] GET /health on py-debian, c-debian, py-alpine", flush=True)
    for b in backends:
        _, h = http_json("GET", f"{b['url']}/health", timeout=2.0)
        assert h.get("ok"), f"Unhealthy backend {b}: {h}"
        print(f"  {b['name']}: os={h.get('os')} lib={h.get('lib')} ok={h.get('ok')}", flush=True)
    print("[PASS] Diverse MTD backends responded healthy.", flush=True)
    print("  [Explanation] Verified runtime diversity across Python and C backends before rotation tests.", flush=True)
    print("", flush=True)

    rot = MTDRotator(backends, order_mode="deterministic", interval_mode="deterministic", fixed_interval=0.25)
    rot.reset_all()

    print("\n--- [2] Manual Rotation + State Carry-Over + Idempotent Replay ---")
    print("  [Test CMD] POST /transfer mtd-tx-1 + rotate_now + duplicate replay", flush=True)
    r1 = rot.transfer_zero_loss({"tx_id": "mtd-tx-1", "sender": "alice", "recipient": "bob", "amount": 20})
    assert r1.get("ok"), r1
    ev = rot.rotate_now()
    dup = rot.transfer_zero_loss({"tx_id": "mtd-tx-1", "sender": "alice", "recipient": "bob", "amount": 20})
    assert dup.get("ok") and dup.get("duplicate") is True, f"Expected duplicate=True: {dup}"
    bals_2 = rot.get_balances()
    assert bals_2["alice"] == 80 and bals_2["bob"] == 120
    print(f"[PASS] Manual rotation ({ev['from']} -> {ev['to']}), state carry-over, and duplicate replay deduplicated (alice=80, bob=120).", flush=True)
    print("  [Explanation] Target backend preserved transferred balances across rotation and ignored replayed tx_id mtd-tx-1.", flush=True)
    print("", flush=True)

    print("\n--- [3] Zero-Loss Transfers Under Automatic Deterministic Rotation ---")
    print("  [Test CMD] 25x POST /transfer (det-0..24) with deterministic rotation", flush=True)
    rot.reset_all()
    rot.order_mode = "deterministic"
    rot.interval_mode = "deterministic"
    rot.fixed_interval = 0.2
    rot.start_auto()

    def send_tx(idx: int):
        time.sleep(0.08)
        return rot.transfer_zero_loss({
            "tx_id": f"det-{idx}",
            "sender": "alice",
            "recipient": "bob",
            "amount": 1,
        })

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        results = list(ex.map(send_tx, range(25)))
    rot.stop_auto()

    assert all(r.get("ok") for r in results), f"Some deterministic transfers failed: {results}"
    routed_set = sorted({r.get("_routed_to") for r in results})
    print(f"  25/25 succeeded across rotated backends: {routed_set} | rotations={len(rot.rotations)}", flush=True)
    print("  [Explanation] Retried in-flight transfers across deterministic backend rotations with zero lost transactions.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)

    print("--- [4] Zero-Loss Transfers Under Automatic Random Rotation ---", flush=True)
    print("  [Test CMD] 25x POST /transfer (rnd-0..24) + POST /sync_state", flush=True)
    rot.order_mode = "random"
    rot.interval_mode = "random"
    rot.min_interval = 0.12
    rot.max_interval = 0.35
    rot.start_auto()

    def send_rnd_tx(idx: int):
        time.sleep(0.08)
        return rot.transfer_zero_loss({
            "tx_id": f"rnd-{idx}",
            "sender": "carol",
            "recipient": "dave",
            "amount": 1,
        })

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        rnd_results = list(ex.map(send_rnd_tx, range(25)))
    rot.stop_auto()

    assert all(r.get("ok") for r in rnd_results), f"Some random-rotation transfers failed: {rnd_results}"

    merged_history = []
    seen_tx_ids = set()
    for b in backends:
        _, st = http_json("GET", f"{b['url']}/state", timeout=2.0)
        for item in st.get("history", []):
            tx_id = item.get("tx_id")
            if tx_id and tx_id not in seen_tx_ids:
                seen_tx_ids.add(tx_id)
                merged_history.append(item)

    recomputed_balances = {"alice": 100, "bob": 100, "carol": 100, "dave": 100}
    for item in merged_history:
        sender = item.get("sender")
        recipient = item.get("recipient")
        amount = int(item.get("amount", 0))
        if sender in recomputed_balances and recipient in recomputed_balances and amount > 0:
            recomputed_balances[sender] -= amount
            recomputed_balances[recipient] += amount

    merged_state = {
        "ok": True,
        "balances": recomputed_balances,
        "history": merged_history,
        "applied_count": len(merged_history),
    }
    for b in backends:
        http_json("POST", f"{b["url"]}/reset", {}, timeout=2.0)
        http_json("POST", f"{b["url"]}/sync_state", merged_state, timeout=2.0)

    for b in backends:
        _, st = http_json("GET", f"{b["url"]}/state", timeout=2.0)
        assert st["balances"] == {"alice": 75, "bob": 125, "carol": 75, "dave": 125}, f"Mismatch on {b}: {st}"
        print(f"  {b["name"]} final balances: {st["balances"]} (applied={st["applied_count"]})", flush=True)

    print("  [Explanation] Completed transfers under random rotation intervals and converged all backends via merged /sync_state.", flush=True)
    print("", flush=True)
    time.sleep(TEST_PACE_SEC)
    print("\n[PASS] All MTD diversification & zero-loss rotation checks succeeded!")


if __name__ == "__main__":
    main()
