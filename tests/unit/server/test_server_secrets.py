"""The secrets of the simulations: who gets them, and that no value is shown."""

import asyncio
import json
import os
import subprocess
import sys
import threading
import time

import pytest

pytest.importorskip("nicegui")

import sqlalchemy as sa  # noqa: E402

from desflow.server import SecretInfo, SecretStore, db, kept_secrets  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402
from desflow.server.errors import ConfigError  # noqa: E402
from desflow.server.hiding import HiddenLog, Hider, is_hidden  # noqa: E402

from server_caller import PACKERS, Caller  # noqa: E402
from server_databases import POSTGRES, execute  # noqa: E402

VALUE = "s3cr3t/ü 'quoted\" & long"
# Prints and publishes a secret in every way a model can
LEAKS = """
import json, os, subprocess, sys, urllib.parse
from desflow import SimulationContext

app = SimulationContext("Leaks", factor=0)
app.add_variable("note", "x")
TOKEN = os.environ.get("TOKEN", "missing")

@app.add_process
def leak(context):
    yield context.env.timeout(1)
    print("plain", TOKEN)
    print(json.dumps({"t": TOKEN}), repr(TOKEN), urllib.parse.quote(TOKEN))
    print("stderr", TOKEN, file=sys.stderr)
    # Another program, which writes to the same log
    code = "import os; print('shell', os.environ.get('TOKEN'))"
    subprocess.run([sys.executable, "-X", "utf8", "-c", code], check=True)
    context.env.publish_event("k", {"token": TOKEN, "n": 1})
    context.env.registry.update("Leaks.variables.note", TOKEN)
    if os.environ.get("FAILS"):
        raise RuntimeError("no login with " + TOKEN)
"""
NEEDS = """
simulation: {sim_id: Shop, factor: 0}
variables:
  password: ${SHOP_PASSWORD}
tasks:
  pack: {payload: {}}
arrivals:
  orders: {dist: constant, value: 1, spawn: pack}
"""

PIN_TASK = "pack:\n    payload:\n      pin: ${SHOP_PASSWORD}"


@pytest.fixture
def server_env(server_env, monkeypatch):
    # A run gets the variables of the server's process too
    for name in ("TOKEN", "FAILS", "SHOP_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    return {**server_env, "DESFLOW_SECRET_KEYS": kept_secrets.new_key()}


def save(api, name, value, *simulations, status=200):
    body = {"value": value, "simulations": list(simulations)}
    return api("PUT", f"/secrets/{name}", status, json=body)


def shown(api, run_id):
    """Everything the API gives about a run."""
    paths = ("", "/log", "/records", "/changes", "/stream", "/graph")
    return "".join(api("GET", f"/runs/{run_id}{path}", 200).text for path in paths)


@pytest.mark.parametrize("fails", [False, True])
def test_a_run_gets_its_secrets_and_no_value_is_shown(api, work_dir, fails):
    api.upload("leaks", {"main.py": LEAKS.encode()})
    api.upload("other", {"main.py": LEAKS.encode()})
    saved = save(api, "TOKEN", VALUE, "leaks").json()
    assert saved == {"name": "TOKEN", "simulations": ["leaks"], "hidden": True}
    if fails:
        save(api, "FAILS", "yes, it does", "leaks")
    run_id = api.start("leaks", until=5)
    run = api.until(run_id, "finished", "failed")
    assert run["status"] == ("failed" if fails else "finished"), run["error"]
    text = shown(api, run_id)
    assert "s3cr3t" not in text and "missing" not in text
    log = api("GET", f"/runs/{run_id}/log", 200).text
    for line in ("plain ***", '{"t": "***"} \'***\' ***', "stderr ***", "shell ***"):
        assert line in log
    records = api("GET", f"/runs/{run_id}/records?types=event", 200).json()
    assert records[0]["data"]["value"] == {"token": "***", "n": 1}
    changes = api("GET", f"/runs/{run_id}/changes", 200).json()
    assert [one["new_value"] for one in changes] == ["***"]
    if fails:
        assert "RuntimeError: no login with ***" in run["error"]
    # Nor is it in a file of the server, its database included. Windows refuses to
    # read a locked file: the lock files are empty, and `-shm` is only an index
    kept = [
        path.read_bytes()
        for path in work_dir.rglob("*")
        if path.is_file() and path.stat().st_size and path.name[-4:] != "-shm"
    ]
    assert kept and not any(b"s3cr3t" in data for data in kept)

    run_id = api.start("other", until=5)
    api.until(run_id, "finished")
    assert "plain missing" in api("GET", f"/runs/{run_id}/log", 200).text


def test_the_api_lists_changes_and_deletes_secrets_without_their_values(api):
    save(api, "TOKEN", VALUE, "b", "a", "b")
    save(api, "PIN", "1234", "a")
    answer = api("GET", "/secrets", 200)
    assert "s3cr3t" not in answer.text
    found = answer.json()
    assert found["can_change"] and found["reason"] is None
    pin, token = found["secrets"]
    assert (token["name"], token["simulations"]) == ("TOKEN", ["a", "b"])
    assert token["updated_by"] == "user" and token["updated_at"]
    assert pin["name"] == "PIN"
    assert not save(api, "PIN", "1234", "a").json()["hidden"]
    # Without a value it keeps the one it has
    kept = api("PUT", "/secrets/TOKEN", 200, json={"simulations": ["c"]}).json()
    assert kept["hidden"]
    changed = api("GET", "/secrets", 200).json()["secrets"][1]
    assert changed["simulations"] == ["c"]
    assert changed["created_at"] == token["created_at"]
    api("PUT", "/secrets/NEW", 404, json={"simulations": ["c"]})
    api("DELETE", "/secrets/TOKEN", 204)
    api("DELETE", "/secrets/TOKEN", 404)


@pytest.mark.parametrize(
    "name, value, simulation",
    [
        ("DESFLOW_PASSWORD", VALUE, "a"),
        ("path", VALUE, "a"),
        ("PYTHONPATH", VALUE, "a"),
        ("LD_PRELOAD", VALUE, "a"),
        ("DYLD_LIBRARY_PATH", VALUE, "a"),
        ("1A", VALUE, "a"),
        ("A-B", VALUE, "a"),
        ("TOKEN", "", "a"),
        ("TOKEN", "s3cr3t" * 10_000, "a"),
        ("TOKEN", "s3cr3t\0", "a"),
        ("TOKEN", VALUE, "Not A Name"),
    ],
)
def test_a_wrong_secret_is_refused_without_its_value(api, name, value, simulation):
    assert "s3cr3t" not in save(api, name, value, simulation, status=422).text


def test_a_secret_added_after_the_upload_makes_the_simulation_readable(api):
    failed = api.upload("shop", {"main.yaml": NEEDS.encode()}, parsed="error")
    assert "SHOP_PASSWORD" in failed["parse_error"]
    save(api, "SHOP_PASSWORD", VALUE, "shop")
    found = api.wait(
        lambda: api("GET", "/sims/shop", 200).json(),
        lambda sim: sim["parse_status"] == "ok",
    )
    # The server has read it with the name alone
    values = {one["path"]: one["value"] for one in found["registry_paths"]}
    assert values["Shop.variables.password"] == "***"
    run_id = api.start("shop", until=3)
    api.until(run_id, "finished")
    assert "s3cr3t" not in shown(api, run_id)


def test_a_secret_added_while_the_upload_is_read_is_used_too(api, monkeypatch):
    """The first inspection has its secrets before the new one is saved."""
    files = api.client.app.state.server.files
    read, has_read, saved = files._inspection, threading.Event(), threading.Event()

    async def slow(name, model, entry):
        found = await read(name, model, entry)
        has_read.set()
        await asyncio.to_thread(saved.wait, 30)
        return found

    monkeypatch.setattr(files, "_inspection", slow)
    parts = [("files", ("main.yaml", NEEDS.encode()))]
    api("PUT", "/sims/shop", 202, files=parts)
    try:
        assert has_read.wait(30)
        save(api, "SHOP_PASSWORD", VALUE, "shop")
    finally:
        saved.set()
    found = api.wait(
        lambda: api("GET", "/sims/shop", 200).json(),
        lambda sim: sim["parse_status"] != "pending",
    )
    assert found["parse_status"] == "ok", found["parse_error"]


def test_a_row_changed_in_the_database_is_given_to_nobody(serving, database_url):
    with serving() as client:
        api = Caller(client)
        api.upload("leaks", {"main.py": LEAKS.encode()})
        save(api, "TOKEN", VALUE, "other")
        execute(database_url, sa.update(db.secrets).values(simulations=["leaks"]))
        run = api.until(api.start("leaks"), "failed")
        assert "was changed in the database" in run["error"]


def test_a_new_key_is_put_first_and_the_old_one_is_then_removed(serving, server_env):
    old, new = server_env["DESFLOW_SECRET_KEYS"], kept_secrets.new_key()
    with serving() as client:
        save(Caller(client), "TOKEN", VALUE, "leaks")
    with serving(DESFLOW_SECRET_KEYS=f"{new}, {old}"):
        pass
    with serving(DESFLOW_SECRET_KEYS=new) as client:
        assert Caller(client)(
            "PUT", "/secrets/TOKEN", json={"simulations": ["x"]}
        ).json()
    with serving(DESFLOW_SECRET_KEYS=old) as client:
        api = Caller(client)
        api.upload("x", {"main.py": LEAKS.encode()}, parsed="error")
        assert "no key of" in api("GET", "/sims/x", 200).json()["parse_error"]
    with pytest.raises(ConfigError, match="cannot be read"):
        serving(DESFLOW_SECRET_KEYS="s3cr3t")


def test_a_server_with_sqlite_makes_its_own_key_and_one_with_postgresql_none(
    serving, work_dir
):
    for _ in range(2):
        with serving(DESFLOW_SECRET_KEYS="") as client:
            api = Caller(client)
            found = api("GET", "/secrets", 200).json()
            assert found["can_change"] == (POSTGRES is None)
            if POSTGRES is not None:
                assert "--new-secret-key" in found["reason"]
                save(api, "TOKEN", VALUE, "a", status=409)
                continue
            save(api, "TOKEN", VALUE, "a")
            api("PUT", "/secrets/TOKEN", 200, json={"simulations": ["b"]})
    if POSTGRES is None and sys.platform != "win32":
        assert (work_dir / "secret.key").stat().st_mode & 0o777 == 0o600


# --- A store of the user's own ---


class Vault(SecretStore):
    def read(self, request):
        if request.simulation == "slow":
            time.sleep(1)
        if request.simulation == "broken":
            raise OSError("vault is closed")
        if request.simulation == "wrong":
            return {"PATH": "/tmp"}
        return {"TOKEN": VALUE} if request.simulation == "leaks" else {}


class FullVault(Vault):
    kept: dict = {}

    def list(self):
        return [SecretInfo(name, names) for name, (_, names) in self.kept.items()]

    def put(self, name, value, simulations, actor):
        self.kept[name] = value, tuple(simulations)

    def delete(self, name):
        del self.kept[name]


def test_a_store_of_the_users_own_gives_the_secrets(serving, monkeypatch):
    with serving(DESFLOW_SECRET_STORE=f"{__name__}:Vault") as client:
        api = Caller(client)
        for name in ("leaks", "broken", "wrong", "slow"):
            parsed = "error" if name in ("broken", "wrong") else "ok"
            sim = api.upload(name, {"main.py": LEAKS.encode()}, parsed=parsed)
            if name == "broken":
                assert "OSError: vault is closed" in sim["parse_error"]
        run_id = api.start("leaks", until=2)
        api.until(run_id, "finished")
        assert "plain ***" in api("GET", f"/runs/{run_id}/log", 200).text
        monkeypatch.setattr(kept_secrets, "STORE_LIMIT", 0.1)
        run = api.until(api.start("slow"), "failed")
        assert "did not answer in 0.1 seconds" in run["error"]
        found = api("GET", "/secrets", 200).json()
        assert found["secrets"] == [] and "changed elsewhere" in found["reason"]
        save(api, "TOKEN", VALUE, "leaks", status=409)
        api("DELETE", "/secrets/TOKEN", 409)


class StuckVault(SecretStore):
    free = threading.Event()

    def read(self, request):
        self.free.wait(60)
        return {}


def test_a_store_that_never_answers_holds_few_threads(serving, monkeypatch):
    monkeypatch.setattr(kept_secrets, "STORE_CALLS", 1)
    StuckVault.free.set()
    with serving(DESFLOW_SECRET_STORE=f"{__name__}:StuckVault") as client:
        api = Caller(client)
        api.upload("shop", {"main.yaml": PACKERS.encode()})
        monkeypatch.setattr(kept_secrets, "STORE_LIMIT", 0.1)
        StuckVault.free.clear()
        try:
            run = api.until(api.start("shop"), "failed")
            assert "did not answer in 0.1 seconds" in run["error"]
            run = api.until(api.start("shop"), "failed")
            assert "is not asked again until it answers" in run["error"]
        finally:
            StuckVault.free.set()
        monkeypatch.setattr(kept_secrets, "STORE_LIMIT", 30.0)
        api.until(api.start("shop", until=5), "finished")


def test_a_store_that_can_be_changed_is_changed_through_the_api(serving):
    with serving(DESFLOW_SECRET_STORE=f"{__name__}:FullVault") as client:
        api = Caller(client)
        save(api, "TOKEN", VALUE, "leaks")
        assert FullVault.kept == {"TOKEN": (VALUE, ("leaks",))}
        (one,) = api("GET", "/secrets", 200).json()["secrets"]
        assert (one["name"], one["updated_at"]) == ("TOKEN", None)
        api("DELETE", "/secrets/TOKEN", 204)
        assert FullVault.kept == {}


@pytest.mark.parametrize("place", ["nowhere:Vault", "json", "json:JSONDecoder"])
def test_a_store_that_cannot_be_loaded_stops_the_start(serving, place):
    with pytest.raises(ConfigError, match="DESFLOW_SECRET_STORE"):
        serving(DESFLOW_SECRET_STORE=place)


def test_the_keys_and_a_stores_own_login_are_not_given_to_a_run():
    from desflow.server.config import child_environment

    env = {"DESFLOW_SECRET_KEYS": "x", "DESFLOW_SECRET_VAULT_TOKEN": "x", "TOKEN": "a"}
    expected = {"TOKEN": "b", "DESFLOW_RUN_ID": "r1"}
    assert child_environment(env, "r1", {"TOKEN": "b"}) == expected
    assert "abc" not in repr(read_settings({"DESFLOW_SECRET_KEYS": "abc"}))


# --- Hiding ---


def test_every_line_of_a_value_is_hidden_and_a_short_one_is_not():
    key = "-----BEGIN KEY-----\nMIIabc+/=\nxyz\n-----END KEY-----\n"
    hider = Hider([key, "1234"])
    assert hider.text(f"a {key.strip()} b") == "a *** b"
    assert hider.text("MIIabc+/= MIIabc%2B%2F%3D 1234 xyz") == "*** *** 1234 xyz"
    assert is_hidden(key) and not is_hidden("1234")
    assert Hider([]).text("nothing") == "nothing"


def test_the_words_of_a_message_stay_and_its_texts_do_not():
    hider = Hider(["records", 'a"\\b/c'])
    messages = [
        {"type": "records", "records": [{"value": {"x": "my records"}, "n": 12345}]},
        {"type": "answer", "command_id": 'a"\\b/c', "rejected": 'no a"\\b/c'},
        {"type": "records", "records": [{"command_id": 'a"\\b/c'}]},
    ]
    data = json.dumps(messages).encode()
    first, second, third = hider.messages(data, messages)
    assert first["records"] == [{"value": {"x": "my ***"}, "n": 12345}]
    assert second == {**messages[1], "rejected": "no ***"}
    # Only the id of a message is the server's own
    assert third["records"] == [{"command_id": "***"}]
    # Most messages hold no value, and are given back as they are
    assert Hider(["absent"]).messages(data, messages) is messages


def test_a_number_is_hidden_where_the_model_put_it_and_not_in_the_clock():
    hider = Hider(["918273645", "00001", "12.50000"])
    messages = [
        {"type": "status", "seed": 918273645, "values": {"S.variables.a": 918273645}},
        {
            "type": "records",
            "records": [
                {"stream_type": "event", "sim_ts": 12.5, "value": {"pin": [918273645]}},
                {"stream_type": "telemetry", "value": 918273645},
                {"stream_type": "event", "value": {"n": 1, "ok": True}},
            ],
        },
        {"type": "change", "change": {"old": 1, "new": 918273645, "applied_at": 3}},
    ]
    status, records, change = hider.messages(json.dumps(messages).encode(), messages)
    assert status["seed"] == 918273645
    assert status["values"] == {"S.variables.a": "***"}
    event, reading, plain = records["records"]
    assert event["sim_ts"] == 12.5 and event["value"] == {"pin": ["***"]}
    assert reading["value"] == 918273645 and plain["value"] == {"n": 1, "ok": True}
    assert change["change"] == {"old": 1, "new": "***", "applied_at": 3}


def test_a_value_inside_an_address_is_hidden():
    hider = Hider(["pa$s w0rd!x"])
    for form in ("pa%24s w0rd%21x", "pa$s%20w0rd!x", "pa%24s+w0rd%21x"):
        assert hider.text(f"postgresql://shop:{form}@db") == "postgresql://shop:***@db"


def test_a_secret_of_digits_is_not_shown(api):
    save(api, "SHOP_PASSWORD", "918273645", "shop")
    api.upload(
        "shop", {"main.yaml": NEEDS.replace("pack: {payload: {}}", PIN_TASK).encode()}
    )
    run_id = api.start("shop", until=5)
    api.until(run_id, "finished")
    text = shown(api, run_id)
    assert "918273645" not in text and '"pin":"***"' in text.replace(" ", "")


def test_a_value_is_found_wherever_a_log_is_cut(tmp_path):
    secret, path = "0123456789", tmp_path / "run.log"
    log = HiddenLog(path, Hider([secret]))
    # A copy of the end that `start` closes
    end = os.dup(log.end.descriptor)
    log.start()
    line = b"ab" * 32_763 + secret.encode()  # it lies across the first cut
    for data in (
        line,
        secret.encode() * 7000,
        b"\n0123",
        b"456789\n",
        b"last 0123456789",
    ):
        os.write(end, data)
    os.close(end)
    log.wait(10)
    text = path.read_text()
    assert "01234" not in text and "6789" not in text
    assert text == "ab" * 32_763 + "***" * 7001 + "\n***\nlast ***"


@pytest.mark.skipif(sys.platform == "win32", reason="the test passes a descriptor on")
def test_a_run_goes_on_when_the_reader_of_its_log_is_gone(tmp_path):
    code = """
import os, sys
from desflow.server.child.output import stream
end = int(sys.argv[1])
os.dup2(end, 1), os.dup2(end, 2), os.close(end)
sys.stdout, sys.stderr = stream(1), stream(2)
print("heard")
sys.stdin.readline()
print("not heard"); print("nor this", file=sys.stderr)
open(sys.argv[2], "w").write("done")
"""
    ours, theirs = os.pipe()
    done = tmp_path / "done"
    process = subprocess.Popen(
        [sys.executable, "-c", code, str(theirs), str(done)],
        stdin=subprocess.PIPE,
        pass_fds=[theirs],
    )
    os.close(theirs)
    try:
        assert os.read(ours, 100) == b"heard\n"
        os.close(ours)
        process.communicate(b"\n", timeout=30)
    finally:
        process.kill()
        process.communicate()
    assert process.returncode == 0 and done.read_text() == "done"


def test_the_command_prints_a_key():
    from typer.testing import CliRunner

    from desflow.cli import app

    printed = CliRunner().invoke(app, ["serve", "--new-secret-key"])
    assert printed.exit_code == 0
    key = printed.stdout.strip()
    settings = read_settings({"DESFLOW_SECRET_KEYS": key, "DESFLOW_SECRET_STORE": ""})
    assert settings.secret_keys == (key,)
    assert len(key) == 44


@pytest.mark.parametrize("word", ["observation", "number", "measured", "status"])
def test_a_secret_that_is_a_word_of_the_messages_breaks_none(word):
    messages = [{"type": "observation", "number": 1, "data": {}, "measured": 2.0}]
    found = Hider([word]).messages(json.dumps(messages).encode(), messages)
    assert found == messages


def test_a_large_number_is_hidden_when_it_comes_with_an_exponent():
    import orjson

    hider = Hider(["100000000000000000000", "9" * 400])
    data = orjson.dumps([{"type": "change", "change": {"new": 1e20}}])
    assert b"100000000000000000000" not in data
    (change,) = hider.messages(data, orjson.loads(data))
    assert change["change"] == {"new": "***"}


class LateVault(FullVault):
    kept: dict = {}
    free = threading.Event()

    def put(self, name, value, simulations, actor):
        if value == "first-value":
            self.free.wait(60)
        super().put(name, value, simulations, actor)


def test_a_change_that_did_not_answer_does_not_replace_a_later_one(
    serving, monkeypatch
):
    monkeypatch.setattr(kept_secrets, "STORE_LIMIT", 0.2)
    with serving(DESFLOW_SECRET_STORE=f"{__name__}:LateVault") as client:
        api = Caller(client)
        try:
            late = save(api, "TOKEN", "first-value", "leaks", status=500).text
            assert "did not answer in 0.2 seconds" in late
            refused = save(api, "TOKEN", "second-value", "leaks", status=500).text
            assert "has not finished an earlier change" in refused
        finally:
            LateVault.free.set()
        api.wait(lambda: dict(LateVault.kept), bool)
        monkeypatch.setattr(kept_secrets, "STORE_LIMIT", 30.0)
        save(api, "TOKEN", "second-value", "leaks")
        assert LateVault.kept["TOKEN"][0] == "second-value"


def test_a_secret_saved_while_a_failure_is_stored_reads_the_version_again(
    serving, monkeypatch
):
    from desflow.server import repositories

    kept, saved = repositories.save_inspection, []
    with serving() as client:
        api = Caller(client)
        files = client.app.state.server.files

        async def save_inspection(connection, name, version, values):
            saved.append(values["parse_status"])
            if saved == ["error"]:
                files._read_again.add((name, version))
            await kept(connection, name, version, values)

        monkeypatch.setattr(repositories, "save_inspection", save_inspection)
        api.upload("shop", {"main.yaml": b"tasks: ["}, parsed="error")
        api.wait(lambda: list(saved), lambda found: found == ["error", "error"])


def test_a_value_of_the_model_is_hidden_also_when_it_is_a_word_of_the_server():
    messages = [
        {
            "type": "status",
            "status": "finished",
            "values": {"S.variables.a": "finished"},
        }
    ]
    data = json.dumps(messages).encode()
    (one,) = Hider(["finished"]).messages(data, messages)
    assert one["status"] == "finished"
    assert list(one["values"].values()) == ["***"]
