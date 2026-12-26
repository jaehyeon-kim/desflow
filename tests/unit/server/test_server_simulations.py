"""Uploads, versions and the requests the server refuses."""

import json
import os
import sys
import time

import pytest

from server_caller import CAPACITY, Caller

BLUEPRINT = """
simulation:
  sim_id: Small
  factor: 0
resources:
  desk:
    current_cap: 1
"""


def test_an_upload_makes_a_version_and_a_second_one_replaces_it(api, packers):
    first = api.upload("packers", packers)
    assert first["kind"] == "yaml" and first["has_graph"]
    paths = {entry["path"]: entry for entry in first["registry_paths"]}
    assert paths[CAPACITY]["value"] == 3 and paths[CAPACITY]["nullable"]
    graph = api("GET", "/sims/packers/graph", 200).json()
    assert graph["summary"].startswith("packers is the busiest resource")
    assert "--verify" not in json.dumps(graph)
    assert graph
    text = packers["main.yaml"].decode()
    assert api("GET", "/sims/packers/files/main.yaml", 200).text == text

    second = api.upload("packers", {"main.yaml": text + "# changed\n", "a/b.txt": "x"})
    assert second["files"] == ["a/b.txt", "main.yaml"]
    assert [v["version"] for v in second["versions"]] == [
        second["version"],
        first["version"],
    ]
    # The folder is replaced, not added to, and the first version is used again
    third = api.upload("packers", packers)
    assert third["version"] == third["current_version"] == first["version"]
    assert len(third["versions"]) == 2


def test_a_version_that_cannot_be_loaded_says_why(api):
    bad = api.upload("bad", {"main.py": "import nothing_like_this"}, parsed="error")
    assert "nothing_like_this" in bad["parse_error"]
    answer = api("POST", "/runs", 422, json={"simulation": "bad"})
    assert "nothing_like_this" in answer.json()["detail"]
    text = "from pathlib import Path\nPath('data.csv').read_text()\n"
    missing = api.upload("missing", {"main.py": text}, parsed="error")
    assert "Path(__file__).parent" in missing["parse_error"]
    ended = api.upload("ended", {"main.py": "import os\nos._exit(3)\n"}, parsed="error")
    assert "the process ended" in ended["parse_error"]


@pytest.mark.parametrize(
    "name, files",
    [
        ("Bad Name", {"main.yaml": "x"}),
        ("none", {"other.yaml": "x", "data.csv": "x"}),
        ("both", {"main.yaml": "x", "main.py": "x"}),
        ("out", {"main.yaml": "x", "../up.txt": "x"}),
        ("clash", {"main.yaml": "x", "a": "x", "a/b/c.txt": "x"}),
        ("long", {"main.yaml": "x", "n" * 300: "x"}),
        ("deep", {"main.yaml": "x", "/".join(["n" * 150] * 4): "x"}),
        ("case", {"main.yaml": "x", "Util.csv": "x", "util.csv": "x"}),
        ("folder", {"main.yaml": "x", "Data": "x", "data/x.csv": "x"}),
    ],
)
def test_an_upload_that_is_no_simulation_is_refused(api, name, files, work_dir):
    parts = [("files", (path, data)) for path, data in files.items()]
    detail = api("PUT", f"/sims/{name}", 422, files=parts).json()["detail"]
    assert isinstance(detail, str)
    assert list((work_dir / "storage" / "sims").iterdir()) == []


@pytest.mark.parametrize(
    "body, said",
    [
        ({"params": {"Shop.nothing": 1}}, "Shop.nothing"),
        ({"params": {CAPACITY: 2.5}}, CAPACITY),
        ({"params": {CAPACITY: 9}}, CAPACITY),
        ({"until": -1}, "until"),
        ({"logical_start_time": "someday"}, "logical_start_time"),
        ({"speed": 3}, "speed"),
        ({"params": {CAPACITY: 2**70}}, "64 bits"),
        ({"params": {CAPACITY: 10**400}}, "64 bits"),
        ({"reason": "a\ud800"}, "cannot be stored"),
    ],
)
def test_a_run_with_a_wrong_value_is_refused(api, packers, body, said):
    api.upload("packers", packers)
    # As text, because the client cannot send a lone surrogate by itself
    text = json.dumps({"simulation": "packers", **body})
    headers = {"Content-Type": "application/json"}
    answer = api("POST", "/runs", 422, content=text, headers=headers)
    assert said in answer.json()["detail"]
    assert api("GET", "/runs", 200).json() == []


def test_a_deleted_simulation_takes_no_run_until_it_is_back(api, packers):
    version = api.upload("packers", packers)["version"]
    api("DELETE", "/sims/packers", 204)
    api("DELETE", "/sims/packers", 404)
    api("POST", "/runs", 409, json={"simulation": "packers"})
    assert api("GET", "/sims", 200).json()["sims"] == []
    listed = api("GET", "/sims?include_deleted=true", 200).json()["sims"]
    assert listed[0]["deleted_at"] is not None
    back = api.upload("packers", packers)
    assert back["version"] == version and back["deleted_at"] is None


def test_what_does_not_exist_is_not_found(api):
    for path in ("/sims/none", "/runs/none", "/sims/none/graph", "/runs/none/log"):
        api("GET", path, 404)
    api("POST", "/runs", 404, json={"simulation": "none"})


def test_a_folder_in_the_storage_becomes_a_simulation(serving, work_dir, packers):
    sims = work_dir / "storage" / "sims"
    (sims / "copied").mkdir(parents=True)
    (sims / "copied" / "main.yaml").write_text(BLUEPRINT)
    (sims / "empty").mkdir()
    (sims / "empty" / "notes.txt").write_text("nothing to run")
    with serving() as client:
        api = Caller(client)
        found = api("GET", "/sims", 200).json()
        assert [sim["name"] for sim in found["sims"]] == ["copied"]
        assert [folder["folder"] for folder in found["rejected"]] == ["empty"]
        api.wait(
            lambda: api("GET", "/sims/copied", 200).json(),
            lambda sim: sim["parse_status"] == "ok",
        )
        run_id = api.start("copied", until=5)
        assert api.until(run_id, "finished")["sim_ts"] == 5


@pytest.mark.parametrize("fails_for_good", [False, True])
def test_a_failed_upload_leaves_the_version_before_it(
    serving, packers, monkeypatch, work_dir, fails_for_good
):
    from desflow.server import app
    from desflow.server.storage import Storage

    monkeypatch.setattr(app, "SYNC_EVERY", 0.2)
    write, broken = Storage.write, []

    def full(self, path, data):
        if path == "sims/packers/new.csv" or (broken and fails_for_good):
            broken.append(path)
            raise OSError("the disk is full")
        write(self, path, data)

    with serving() as client:
        api = Caller(client)
        before = api.upload("packers", {**packers, "data.csv": "1"})
        monkeypatch.setattr(Storage, "write", full)
        parts = [("files", ("main.yaml", BLUEPRINT)), ("files", ("new.csv", "2"))]
        with pytest.raises(OSError):
            api("PUT", "/sims/packers", files=parts)
        time.sleep(1)  # some looks at the folder
        after = api("GET", "/sims/packers", 200).json()
        assert after["current_version"] == before["version"]
        folder = work_dir / "storage" / "sims" / "packers"
        found = sorted(path.name for path in folder.iterdir())
        assert found == ([] if fails_for_good else ["data.csv", "main.yaml"])


def test_a_single_file_can_have_any_name(api, packers):
    first = api.upload("packers", packers)
    second = api.upload("packers", {"packers.yaml": packers["main.yaml"]})
    assert second["files"] == ["main.yaml"]
    assert second["version"] == first["version"]


def test_a_file_can_take_the_place_of_a_folder(api, packers):
    api.upload("packers", {**packers, "a/b.txt": "x"})
    second = api.upload("packers", {**packers, "a": "x"})
    assert second["files"] == ["a", "main.yaml"]
    third = api.upload("packers", {**packers, "a/b.txt": "x"})
    assert third["files"] == ["a/b.txt", "main.yaml"]


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no such modes")
@pytest.mark.parametrize("closed", ["bad", "bad/main.yaml"])
def test_a_folder_that_cannot_be_read_does_not_stop_the_server(
    serving, work_dir, closed
):
    sims = work_dir / "storage" / "sims"
    for name in ("good", "bad"):
        (sims / name).mkdir(parents=True)
        (sims / name / "main.yaml").write_text(BLUEPRINT)
    (sims / closed).chmod(0)
    try:
        with serving() as client:
            found = Caller(client)("GET", "/sims", 200).json()
    finally:
        (sims / closed).chmod(0o755)
    assert [sim["name"] for sim in found["sims"]] == ["good"]
    assert [folder["folder"] for folder in found["rejected"]] == ["bad"]
    assert "cannot be read" in found["rejected"][0]["error"]


def test_a_stopping_server_ends_an_inspection(serving):
    slow = "import time\ntime.sleep(50)\n"
    started = time.monotonic()
    with serving() as client:
        parts = [("files", ("main.py", slow))]
        Caller(client)("PUT", "/sims/slow", 202, files=parts)
        time.sleep(1.5)
    assert time.monotonic() - started < 20


@pytest.mark.skipif(sys.platform == "win32", reason="copies a file descriptor")
def test_an_inspection_ends_with_its_process_when_the_pipe_stays_open(
    tmp_path, monkeypatch
):
    """Windows keeps the pipe open when the process is killed while it starts."""
    from desflow.server.loops import file_sync

    copies = []

    def start_and_kill(process):
        copies.append(os.dup(process._args[0].fileno()))
        process.start()
        process.kill()

    monkeypatch.setattr(file_sync.child, "start", start_and_kill)
    files = file_sync.FileSync(None, None, None, None)  # type: ignore[arg-type]
    spec = {"folder": str(tmp_path), "entry": "main.py", "work_dir": str(tmp_path)}
    started = time.monotonic()
    found = files._inspect_in_child({**spec, "env": {}})
    os.close(copies[0])
    assert "the process ended while it loaded" in found["error"]
    assert time.monotonic() - started < 20


def test_with_no_login_only_this_machine_is_answered(serving):
    with serving(DESFLOW_AUTH="none") as client:
        assert client.get("/api/v1/sims").status_code == 200
        other = client.get("/api/v1/sims", headers={"Host": "example.com"})
        assert other.status_code == 400


def test_with_the_default_password_only_this_machine_is_answered(serving):
    with serving() as client:
        other = client.get("/api/v1/health", headers={"Host": "example.com"})
        assert other.status_code == 400
    with serving(DESFLOW_PASSWORD="another") as client:
        other = client.get("/api/v1/health", headers={"Host": "example.com"})
        assert other.status_code == 200


def test_a_second_server_on_one_database_does_not_start(serving):
    from desflow.server.errors import ConfigError

    with serving():
        with pytest.raises(ConfigError, match="another desflow server"):
            with serving():
                pass
    with serving():
        pass
