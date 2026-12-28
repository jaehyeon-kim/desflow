"""A caller of the server's API, for the tests in this folder."""

import contextlib
import random
import socket
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
_EXAMPLE = ROOT / "examples" / "gallery" / "orders_wait_for_busy_packers.yaml"
# A paced run must not fail when the machine of the tests falls behind the clock
PACKERS = _EXAMPLE.read_text(encoding="utf-8").replace(
    "  factor: 0\n", "  factor: 0\n  strict: false\n"
)
assert "strict: false" in PACKERS
CAPACITY = "Shop.resources.packers.current_cap"
LOGIN = ("user", "password")


def free_port():
    """A free port outside the range from which the system gives ports to connections,
    so that no other program gets it before the server takes it."""
    while True:
        port = random.randrange(20_000, 30_000)
        with socket.socket() as one, contextlib.suppress(OSError):
            one.bind(("127.0.0.1", port))
            return port


class Caller:
    """Calls the API, and waits for what it reports."""

    def __init__(self, client):
        self.client = client

    def __call__(self, method, path, status=None, **given):
        given.setdefault("auth", LOGIN)
        answer = self.client.request(method, f"/api/v1{path}", **given)
        if status is not None:
            assert answer.status_code == status, answer.text
        return answer

    def upload(self, name, files, parsed="ok"):
        parts = [("files", (path, data)) for path, data in files.items()]
        version = self("PUT", f"/sims/{name}", 202, files=parts).json()["version"]
        found = self.wait(
            lambda: self("GET", f"/sims/{name}?version={version}", 200).json(),
            lambda sim: sim["parse_status"] != "pending",
        )
        assert found["parse_status"] == parsed, found["parse_error"]
        return found

    def start(self, simulation, **given):
        body = {"simulation": simulation, **given}
        return self("POST", "/runs", 201, json=body).json()["run_id"]

    def run(self, run_id):
        return self("GET", f"/runs/{run_id}", 200).json()

    def until(self, run_id, *statuses, seconds=30):
        return self.wait(
            lambda: self.run(run_id), lambda run: run["status"] in statuses, seconds
        )

    @staticmethod
    def wait(look, good, seconds=30):
        end = time.monotonic() + seconds
        while True:
            found = look()
            if good(found):
                return found
            assert time.monotonic() < end, f"still {found}"
            time.sleep(0.05)
