import argparse
import asyncio
import json
import threading

DEFAULT_BALANCES = {"alice": 100, "bob": 100, "carol": 100, "dave": 100}


class AsyncBank:
    def __init__(self, variant: str, os_name: str, lib_name: str):
        self.variant = variant
        self.os_name = os_name
        self.lib_name = lib_name
        self.lock = threading.RLock()
        self.balances = dict(DEFAULT_BALANCES)
        self.applied = {}
        self.history = []

    def reset(self):
        with self.lock:
            self.balances = dict(DEFAULT_BALANCES)
            self.applied = {}
            self.history = []
            return self.snapshot()

    def sync_state(self, snap: dict):
        with self.lock:
            if isinstance(snap.get("balances"), dict):
                for k, v in snap["balances"].items():
                    if k not in self.balances:
                        self.balances[k] = int(v)
            if isinstance(snap.get("history"), list):
                for item in snap["history"]:
                    if not isinstance(item, dict) or not item.get("ok"):
                        continue
                    tx_id = str(item.get("tx_id", "")).strip()
                    if not tx_id or tx_id in self.applied:
                        continue
                    sender = str(item.get("sender", "")).strip()
                    recipient = str(item.get("recipient", "")).strip()
                    amount = int(item.get("amount", 0))
                    if sender in self.balances and recipient in self.balances and amount > 0:
                        self.balances[sender] -= amount
                        self.balances[recipient] += amount
                    rec = dict(item)
                    rec["duplicate"] = False
                    self.applied[tx_id] = rec
                    self.history.append(dict(rec))
            return self.snapshot()

    def transfer(self, req: dict):
        tx_id = str(req.get("tx_id", "")).strip()
        sender = str(req.get("sender", "")).strip()
        recipient = str(req.get("recipient", "")).strip()
        amount = int(req.get("amount", 0))

        with self.lock:
            if tx_id and tx_id in self.applied:
                rec = dict(self.applied[tx_id])
                rec["duplicate"] = True
                rec["balances"] = dict(self.balances)
                return 200, rec
            if not tx_id or sender not in self.balances or recipient not in self.balances:
                return 400, {"ok": False, "error": "invalid_account_or_tx_id"}
            if sender == recipient or amount <= 0:
                return 400, {"ok": False, "error": "invalid_transfer_params"}
            if self.balances[sender] < amount:
                return 409, {"ok": False, "error": "insufficient_funds", "balances": dict(self.balances)}

            self.balances[sender] -= amount
            self.balances[recipient] += amount
            rec = {
                "ok": True,
                "duplicate": False,
                "tx_id": tx_id,
                "sender": sender,
                "recipient": recipient,
                "amount": amount,
                "variant": self.variant,
            }
            if tx_id:
                self.applied[tx_id] = dict(rec)
            self.history.append(dict(rec))
            out = dict(rec)
            out["balances"] = dict(self.balances)
            return 200, out

    def snapshot(self):
        with self.lock:
            return {
                "ok": True,
                "variant": self.variant,
                "os": self.os_name,
                "lib": self.lib_name,
                "balances": dict(self.balances),
                "applied_count": len(self.applied),
                "history": list(self.history),
            }


def _http_status_line(code: int) -> bytes:
    phrases = {
        200: b"OK",
        400: b"Bad Request",
        404: b"Not Found",
        409: b"Conflict",
    }
    return f"HTTP/1.1 {code} ".encode() + phrases.get(code, b"OK") + b"\r\n"


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, bank: AsyncBank):
    try:
        req_line = await reader.readline()
        if not req_line:
            writer.close()
            await writer.wait_closed()
            return
        parts = req_line.decode("utf-8", errors="replace").strip().split()
        method = parts[0] if len(parts) > 0 else "GET"
        path = parts[1] if len(parts) > 1 else "/"

        content_len = 0
        while True:
            hdr = await reader.readline()
            if not hdr or hdr == b"\r\n":
                break
            line = hdr.decode("utf-8", errors="replace").strip()
            if line.lower().startswith("content-length:"):
                content_len = int(line.split(":", 1)[1].strip())

        body_raw = await reader.readexactly(content_len) if content_len > 0 else b"{}"

        if method == "GET":
            if path == "/health":
                code, obj = 200, {"ok": True, "variant": bank.variant, "os": bank.os_name, "lib": bank.lib_name}
            elif path == "/balances":
                code, obj = 200, {"ok": True, "balances": bank.snapshot()["balances"]}
            elif path == "/state":
                code, obj = 200, bank.snapshot()
            else:
                code, obj = 404, {"ok": False, "error": "not_found"}
        elif method == "POST":
            try:
                data = json.loads(body_raw.decode("utf-8"))
            except Exception:
                code, obj = 400, {"ok": False, "error": "invalid_json"}
            else:
                if path == "/transfer":
                    code, obj = bank.transfer(data)
                elif path == "/reset":
                    code, obj = 200, bank.reset()
                elif path == "/sync_state":
                    code, obj = 200, bank.sync_state(data)
                else:
                    code, obj = 404, {"ok": False, "error": "not_found"}
        else:
            code, obj = 404, {"ok": False, "error": "method_not_allowed"}

        payload = json.dumps(obj).encode("utf-8")
        headers = (
            _http_status_line(code)
            + b"Content-Type: application/json\r\n"
            + f"Content-Length: {len(payload)}\r\n".encode()
            + b"Connection: close\r\n\r\n"
        )
        writer.write(headers + payload)
        await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def run_server(host: str, port: int, bank: AsyncBank):
    server = await asyncio.start_server(lambda r, w: handle_client(r, w, bank), host, port)
    async with server:
        await server.serve_forever()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=6003)
    ap.add_argument("--variant", default="alpine-asyncio")
    ap.add_argument("--os", dest="os_name", default="alpine-3.24")
    ap.add_argument("--lib", default="asyncio.streams")
    args = ap.parse_args()

    bank = AsyncBank(args.variant, args.os_name, args.lib)
    asyncio.run(run_server(args.host, args.port, bank))


if __name__ == "__main__":
    main()
