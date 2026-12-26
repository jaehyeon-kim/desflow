"""Starts the server's image and runs a simulation in it, before it is published.

    python scripts/smoke_image.py <image>
    python scripts/smoke_image.py <image> --services

Without `--services` one container keeps its state in a volume. With it a server and two
workers use the `postgres` and `storage` profiles of odctl, which are started before.
It needs only the standard library and Docker.
"""

import argparse
import base64
import json
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MODEL = ROOT / "examples/gallery/orders_wait_for_busy_packers.yaml"
CAPACITY = "Shop.resources.packers.current_cap"
PORT = 18090
PASSWORD = "smoke-test"
# Makes the bucket, which the `storage` profile does not have
BUCKET = """
import sys
from pyarrow import fs
host, name = sys.argv[1:]
s3 = fs.S3FileSystem(
    access_key="user", secret_key="password", endpoint_override=host,
    scheme="http", allow_bucket_creation=True, region="us-east-1",
)
s3.create_dir(name)
"""
# Removes the bucket and the database again
CLEAN = """
import asyncio, sys
import asyncpg
from pyarrow import fs
host, name, url, database = sys.argv[1:]
s3 = fs.S3FileSystem(
    access_key="user", secret_key="password", endpoint_override=host,
    scheme="http", allow_bucket_deletion=True, region="us-east-1",
)
async def drop():
    connection = await asyncpg.connect(url)
    await connection.execute(f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
    await connection.close()
asyncio.run(drop())
s3.delete_dir(name)
"""


def docker(*args: str, check: bool = True, seconds: "float | None" = None) -> str:
    """Runs a docker command and gives what it prints.

    Args:
        *args: Its arguments.
        check: Whether an error of the command ends the test.
        seconds: How long it may take, or None for any time.
    """
    command = ["docker", *args]
    done = subprocess.run(command, capture_output=True, text=True, timeout=seconds)
    if check and done.returncode:
        raise SystemExit(f"docker {' '.join(args[:3])} failed: {done.stderr}")
    return done.stdout + done.stderr


def call(method: str, path: str, body: "object | None" = None) -> dict:
    """Calls the server's API.

    Args:
        method: The HTTP method.
        path: The path below `/api/v1`.
        body: A dict for JSON, bytes for the file of a simulation, or nothing.
    """
    url = f"http://127.0.0.1:{PORT}/api/v1{path}"
    request = urllib.request.Request(url, method=method)
    login = base64.b64encode(f"user:{PASSWORD}".encode()).decode()
    request.add_header("Authorization", f"Basic {login}")
    data = None
    if isinstance(body, bytes):
        kind = "multipart/form-data; boundary=part"
        head = (
            '--part\r\nContent-Disposition: form-data; name="files"; '
            'filename="main.yaml"\r\n\r\n'
        )
        data = head.encode() + body + b"\r\n--part--\r\n"
        request.add_header("Content-Type", kind)
    elif body is not None:
        data = json.dumps(body).encode()
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, data, timeout=30) as answer:
            return json.loads(answer.read())
    except urllib.error.HTTPError as exc:
        if exc.code == 503:  # not ready yet, so `until` asks again
            raise
        raise SystemExit(f"{method} {path}: {exc.code} {exc.read().decode()}") from None


def until(look, good, seconds: float = 90) -> dict:
    """Asks again until the answer is good.

    Args:
        look: Gives the answer.
        good: Whether it is the one to wait for.
        seconds: How long to wait at most.
    """
    end = time.monotonic() + seconds
    while True:
        try:
            found = look()
        except (OSError, urllib.error.URLError):
            found = {}
        if found and good(found):
            return found
        if time.monotonic() > end:
            raise SystemExit(f"still {found}")
        time.sleep(0.3)


def check_run() -> str:
    """Uploads the example, changes a run while it goes, stops it, and gives its id."""
    model = MODEL.read_text(encoding="utf-8")
    model = model.replace("  factor: 0\n", "  factor: 0\n  strict: false\n")
    call("PUT", "/sims/packers", model.encode())
    until(lambda: call("GET", "/sims/packers"), lambda sim: sim["parse_status"] == "ok")
    run_id = call("POST", "/runs", {"simulation": "packers", "factor": 1})["run_id"]
    path = f"/runs/{run_id}"
    until(lambda: call("GET", path), lambda run: run["status"] == "running")
    changed = call("PATCH", f"{path}/params", {"params": {CAPACITY: 2}})
    # A change that takes longer is `pending`, and the value below shows its end
    assert CAPACITY in [*changed["applied"], *changed["pending"]], changed
    until(
        lambda: call("GET", path),
        lambda run: run["live"] and run["live"]["values"].get(CAPACITY) == 2,
    )
    call("POST", f"{path}/stop")
    until(lambda: call("GET", path), lambda run: run["status"] == "stopped")
    fast = call("POST", "/runs", {"simulation": "packers", "until": 500})["run_id"]
    until(lambda: call("GET", f"/runs/{fast}"), lambda run: run["status"] == "finished")
    return run_id


def smoke_alone(image: str, names: str) -> None:
    """One container with a volume: it refuses the public password, runs a simulation,
    and has its state again after it is replaced.

    Args:
        image: The image.
        names: What the names of the containers and the volume begin with.
    """
    refused = docker(
        "run", "--name", f"{names}-refused", image, check=False, seconds=60
    )
    assert "default password" in refused, refused
    volume = f"{names}-data"
    docker("volume", "create", volume)
    command = (
        *("run", "--detach", "--name", f"{names}-server"),
        *("--publish", f"127.0.0.1:{PORT}:8090", "--volume", f"{volume}:/data"),
        *("--env", f"DESFLOW_PASSWORD={PASSWORD}", image),
    )
    docker(*command)
    until(lambda: call("GET", "/health"), lambda found: found["db"] == "ok")
    run_id = check_run()
    docker("stop", "--time", "60", f"{names}-server")
    code = docker("inspect", "--format", "{{.State.ExitCode}}", f"{names}-server")
    # uvicorn ends itself with the same signal once its shutdown is complete
    assert code.strip() in ("0", "143"), code
    docker("rm", f"{names}-server")
    docker(*command)
    found = until(lambda: call("GET", f"/runs/{run_id}"), bool)
    assert found["status"] == "stopped", found


def smoke_services(
    image: str, names: str, network: str, postgres: str, storage: str
) -> None:
    """A server and two workers on PostgreSQL and S3.

    Args:
        image: The image.
        names: What the names of the containers begin with.
        network: The Docker network of the services.
        postgres: The host and port of PostgreSQL.
        storage: The host and port of the S3 API.
    """
    place = names.replace("-", "_")
    docker(
        *("run", "--rm", "--network", network, image),
        *("python", "-c", BUCKET, storage, names),
    )
    settings = {
        "DESFLOW_PASSWORD": PASSWORD,
        "DESFLOW_EXECUTOR": "postgres",
        "DESFLOW_DATABASE_URL": f"postgresql://user:password@{postgres}/{place}",
        "DESFLOW_STORAGE_URI": f"s3://{names}?endpoint_override={storage}&scheme=http",
        "DESFLOW_STORAGE_ACCESS_KEY_ID": "user",
        "DESFLOW_STORAGE_SECRET_ACCESS_KEY": "password",
        "DESFLOW_MAX_RUNS": "1",
    }
    env = [part for item in settings.items() for part in ("--env", "=".join(item))]
    common = ("run", "--detach", "--network", network, *env)
    for name in ("worker-a", "worker-b"):
        docker(*common, "--name", f"{names}-{name}", image, "desflow", "worker")
    docker(
        *(*common, "--name", f"{names}-server"),
        *("--publish", f"127.0.0.1:{PORT}:8090", image),
    )
    until(lambda: call("GET", "/health"), lambda found: found["workers"] == 2)
    check_run()
    # One run for each worker at once
    body = {"simulation": "packers", "factor": 1}
    ids = [call("POST", "/runs", body)["run_id"] for _ in range(2)]
    for run_id in ids:
        until(
            lambda run_id=run_id: call("GET", f"/runs/{run_id}"),
            lambda run: run["status"] == "running",
        )
    docker("stop", "--time", "60", f"{names}-worker-a", f"{names}-worker-b")
    found = [call("GET", f"/runs/{run_id}")["status"] for run_id in ids]
    assert found == ["stopped", "stopped"], found


def main() -> None:
    """Runs one of the two tests, and removes what it started."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    parser.add_argument("--services", action="store_true")
    parser.add_argument("--network", default="odctl")
    parser.add_argument("--postgres", default="postgres:5432")
    parser.add_argument("--storage", default="seaweed:8333")
    given = parser.parse_args()
    names = f"desflow-smoke-{uuid.uuid4().hex[:8]}"
    containers = [
        f"{names}-{name}" for name in ("server", "worker-a", "worker-b", "refused")
    ]
    try:
        if given.services:
            where = given.network, given.postgres, given.storage
            smoke_services(given.image, names, *where)
        else:
            smoke_alone(given.image, names)
    except BaseException:
        for name in containers:
            print(f"== {name}\n{docker('logs', '--tail', '40', name, check=False)}")
        raise
    finally:
        docker("rm", "--force", *containers, check=False)
        docker("volume", "rm", f"{names}-data", check=False)
        if given.services:
            admin = f"postgresql://user:password@{given.postgres}/postgres"
            docker(
                *("run", "--rm", "--network", given.network, given.image),
                *("python", "-c", CLEAN, given.storage, names),
                *(admin, names.replace("-", "_")),
                check=False,
            )
    print(f"{given.image} works{' with its services' if given.services else ''}.")


if __name__ == "__main__":
    main()
