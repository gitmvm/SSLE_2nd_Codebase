import argparse
import subprocess
import sys
from pathlib import Path

CLUSTER_NODES = ["node0", "node1", "node2", "node3", "node4"]


def cleanup_cluster_processes() -> None:
    print("[Cleanup] Stopping leftover consensus processes on node0-node4...")
    kill_cmd = (
        "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
        "for d in /proc/[0-9]*; do "
        "pid=${d#/proc/}; "
        "[ \"$pid\" = \"$$\" ] && continue; "
        "if grep -qaE '(multi_paxos|pbft_node|om1_node)\\.py' \"$d/cmdline\" 2>/dev/null; then "
        "kill -9 \"$pid\" 2>/dev/null || true; "
        "fi; "
        "done"
    )
    for name in CLUSTER_NODES:
        subprocess.run(
            ["incus", "exec", name, "--", "/bin/sh", "-c", kill_cmd],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def run_cmd(label: str, cmd: list[str], cwd: Path) -> None:
    print(f"\n================ [{label}] ================")
    print("CMD:", " ".join(cmd))
    res = subprocess.run(cmd, cwd=str(cwd))
    if res.returncode != 0:
        print(f"[FAIL] {label} exited with code {res.returncode}")
        sys.exit(res.returncode)
    print(f"[PASS] {label}")


def main() -> None:
    root = Path.home() / "ssle-consensus"

    ap = argparse.ArgumentParser(description="Run Paxos, BFT, and MTD test suites")
    ap.add_argument("--paxos-test", default=str(root / "run_tests.py"), help="Path to Paxos test runner")
    ap.add_argument("--bft-test", default=str(root / "bft/run_bft_tests.py"), help="Path to BFT test runner")
    ap.add_argument("--mtd-test", default=str(root / "mtd/run_mtd_tests.py"), help="Path to MTD test runner")
    ap.add_argument("--skip-paxos", action="store_true")
    ap.add_argument("--skip-bft", action="store_true")
    ap.add_argument("--skip-mtd", action="store_true")
    ap.add_argument("--no-cleanup", action="store_true", help="Skip pre-run process cleanup")
    args = ap.parse_args()

    if not args.no_cleanup:
        cleanup_cluster_processes()

    if not args.skip_paxos:
        run_cmd("PAXOS", [sys.executable, args.paxos_test], root)

    if not args.skip_bft:
        run_cmd("BFT", [sys.executable, args.bft_test], root / "bft")

    if not args.skip_mtd:
        run_cmd("MTD", [sys.executable, args.mtd_test], root / "mtd")

    print("\n[ALL PASS] Paxos, BFT, and MTD suites succeeded.")


if __name__ == "__main__":
    main()
