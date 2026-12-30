import argparse
import json
import uuid
from network import send_rpc


def main():
    p = argparse.ArgumentParser(description="Paxos Banking Client")
    p.add_argument("--mode", choices=["single", "multi"], required=True)
    p.add_argument("--node", type=int, default=0)
    p.add_argument("--op", choices=["deposit", "withdraw", "transfer", "balance", "state"], required=True)
    p.add_argument("--account", default="global")
    p.add_argument("--source")
    p.add_argument("--dest")
    p.add_argument("--amount", type=float, default=0.0)
    p.add_argument("--req-id", default=None)
    args = p.parse_args()

    if args.op == "state":
        print(json.dumps(send_rpc(args.node, "/state", {}, timeout=2.0), indent=2))
        return

    path = "/propose" if args.mode == "single" else "/request"
    payload = {
        "req_id": args.req_id or str(uuid.uuid4()),
        "op": args.op,
        "account": args.account,
        "source": args.source,
        "destination": args.dest,
        "amount": args.amount,
    }
    print(json.dumps(send_rpc(args.node, path, payload, timeout=3.0), indent=2))


if __name__ == "__main__":
    main()
