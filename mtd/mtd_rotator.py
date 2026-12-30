import json
import random
import threading
import time
import urllib.error
import urllib.request


def http_json(method: str, url: str, payload: dict | None = None, timeout: float = 2.0):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
        return resp.status, json.loads(raw) if raw else {}


class MTDRotator:
    def __init__(
        self,
        backends: list[dict],
        order_mode: str = "deterministic",
        interval_mode: str = "deterministic",
        fixed_interval: float = 0.8,
        min_interval: float = 0.3,
        max_interval: float = 1.2,
    ):
        if not backends:
            raise ValueError("At least one backend is required")
        self.backends = backends
        self.order_mode = order_mode
        self.interval_mode = interval_mode
        self.fixed_interval = fixed_interval
        self.min_interval = min_interval
        self.max_interval = max_interval

        self.lock = threading.Lock()
        self.active_idx = 0
        self.rotations = []
        self._stop_event = threading.Event()
        self._thread = None

    def current_backend(self) -> dict:
        with self.lock:
            return dict(self.backends[self.active_idx])

    def _next_index_locked(self) -> int:
        if len(self.backends) == 1:
            return 0
        if self.order_mode == "deterministic":
            return (self.active_idx + 1) % len(self.backends)
        choices = [i for i in range(len(self.backends)) if i != self.active_idx]
        return random.choice(choices)

    def _next_sleep(self) -> float:
        if self.interval_mode == "deterministic":
            return self.fixed_interval
        return random.uniform(self.min_interval, self.max_interval)

    def rotate_now(self, target_idx: int | None = None) -> dict:
        with self.lock:
            src_idx = self.active_idx
            dst_idx = self._next_index_locked() if target_idx is None else target_idx
            src = self.backends[src_idx]
            dst = self.backends[dst_idx]

            snap = {}
            try:
                _, snap = http_json("GET", f"{src['url']}/state", timeout=2.0)
                if snap.get("ok"):
                    http_json("POST", f"{dst['url']}/sync_state", snap, timeout=2.0)
            except Exception:
                pass

            self.active_idx = dst_idx
            event = {
                "ts": time.time(),
                "from": src["name"],
                "to": dst["name"],
                "order_mode": self.order_mode,
                "interval_mode": self.interval_mode,
            }
            self.rotations.append(event)
        return event

    def start_auto(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()

        def _loop():
            while not self._stop_event.wait(self._next_sleep()):
                self.rotate_now()

        self._thread = threading.Thread(target=_loop, daemon=True)
        self._thread.start()

    def stop_auto(self):
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=2.0)

    def reset_all(self):
        for b in self.backends:
            http_json("POST", f"{b['url']}/reset", {}, timeout=2.0)
        with self.lock:
            self.active_idx = 0
            self.rotations = []

    def transfer_zero_loss(self, tx: dict, max_retries: int = 8) -> dict:
        last_err = None
        for _ in range(max_retries):
            b = self.current_backend()
            try:
                code, resp = http_json("POST", f"{b['url']}/transfer", tx, timeout=2.0)
                if code == 200 and resp.get("ok"):
                    resp["_routed_to"] = b["name"]
                    return resp
                if code in (400, 409):
                    resp["_routed_to"] = b["name"]
                    return resp
                last_err = f"http_{code}: {resp}"
            except (urllib.error.URLError, TimeoutError, ConnectionResetError, OSError) as exc:
                last_err = str(exc)
                time.sleep(0.05)
        return {"ok": False, "error": f"transfer_failed_after_retries: {last_err}"}

    def get_balances(self) -> dict:
        b = self.current_backend()
        _, resp = http_json("GET", f"{b['url']}/balances", timeout=2.0)
        return resp.get("balances", {})
