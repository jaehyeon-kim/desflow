"""The server's settings, and its rules for names, files, values and statuses."""

from datetime import datetime, timedelta, timezone

import pytest

from desflow.server import domain
from desflow.server.config import DEFAULT_PASSWORD, child_environment, read_settings
from desflow.server.errors import ConfigError, Invalid

PATHS = [
    {"path": "S.resources.a.current_cap", "type": "int", "nullable": True, "value": 3},
    {"path": "S.resources.a.max_cap", "type": "int", "nullable": True, "value": 5},
    {"path": "S.service.a.mean", "type": "number", "nullable": False, "value": 240},
    {"path": "S.variables.open", "type": "bool", "nullable": False, "value": True},
    {"path": "S.variables.mode", "type": "str", "nullable": False, "value": "fast"},
    {"path": "S.variables.steps", "type": "json", "nullable": False, "value": [1]},
]
CURRENT, MOST = PATHS[0]["path"], PATHS[1]["path"]


def test_the_defaults_need_no_setting(tmp_path):
    settings = read_settings({"DESFLOW_WORK_DIR": str(tmp_path)})
    assert settings.database_url == f"sqlite+aiosqlite:///{tmp_path / 'desflow.db'}"
    assert settings.storage_uri == (tmp_path / "storage").as_uri()
    assert settings.lock_file == tmp_path / "desflow.db.lock"
    assert (settings.auth, settings.user, settings.host) == (
        "basic",
        "user",
        "127.0.0.1",
    )


@pytest.mark.parametrize(
    "scheme", ["postgresql", "postgres", "postgresql+asyncpg"], ids=str
)
def test_a_postgresql_url_gets_the_driver_and_has_no_lock_file(scheme):
    given = f"{scheme}://u:secret@h:5432/d"
    settings = read_settings({"DESFLOW_DATABASE_URL": given})
    assert settings.database_url == "postgresql+asyncpg://u:secret@h:5432/d"
    assert settings.lock_file is None and "secret" not in repr(settings)


@pytest.mark.parametrize(
    "env, host, message",
    [
        ({}, "0.0.0.0", "default password"),
        ({"DESFLOW_PASSWORD": DEFAULT_PASSWORD}, "0.0.0.0", "default password"),
        ({"DESFLOW_AUTH": "none"}, "0.0.0.0", "no login"),
        ({"DESFLOW_AUTH": "none", "DESFLOW_PASSWORD": "x"}, "::", "no login"),
        ({"DESFLOW_AUTH": "ldap"}, "127.0.0.1", "basic or none"),
        ({"DESFLOW_EXECUTOR": "celery"}, "127.0.0.1", "local or postgres"),
        ({"DESFLOW_MAX_RUNS": "0"}, "127.0.0.1", "whole number"),
        ({"DESFLOW_STORAGE_ACCESS_KEY_ID": "k"}, "127.0.0.1", "together"),
        ({"DESFLOW_DATABASE_URL": "mysql://u:secret@h/d"}, "127.0.0.1", "SQLite file"),
        ({"DESFLOW_DATABASE_URL": "postgresql://secret"}, "127.0.0.1", "SQLite file"),
        ({"DESFLOW_FAILURE_URL": "hooks/secret"}, "127.0.0.1", "starts with http"),
        ({"DESFLOW_ALLOWED_ORIGINS": "*"}, "127.0.0.1", "without a path"),
        ({"DESFLOW_ALLOWED_ORIGINS": "https://a.b/c"}, "127.0.0.1", "without a path"),
        ({"DESFLOW_ALLOWED_ORIGINS": "https://*.b"}, "127.0.0.1", "without a path"),
    ],
)
def test_a_setting_that_is_wrong_or_unsafe_stops_the_start(env, host, message):
    with pytest.raises(ConfigError, match=message) as raised:
        read_settings(env, host)
    assert "secret" not in str(raised.value)


def test_a_server_other_machines_reach_starts_with_a_password_of_its_own():
    assert read_settings({"DESFLOW_PASSWORD": "mine"}, "0.0.0.0").password == "mine"
    allowed = {"DESFLOW_ALLOW_DEFAULT_PASSWORD": "true"}
    assert read_settings(allowed, "0.0.0.0").password == DEFAULT_PASSWORD


def test_the_settings_do_not_show_their_secrets():
    env = {
        "DESFLOW_PASSWORD": "hidden1",
        "DESFLOW_FAILURE_URL": "https://h/hidden2",
        "DESFLOW_STORAGE_ACCESS_KEY_ID": "hidden3",
        "DESFLOW_STORAGE_SECRET_ACCESS_KEY": "hidden4",
    }
    assert "hidden" not in repr(read_settings(env))


def test_a_run_gets_the_environment_without_the_servers_settings():
    env = {
        "PATH": "/bin",
        "TOPIC": "orders",
        "DESFLOW_PASSWORD": "x",
        "DESFLOW_DATABASE_URL": "x",
        "DESFLOW_FAILURE_URL": "x",
        "NICEGUI_STORAGE_PATH": "x",
    }
    expected = {"PATH": "/bin", "TOPIC": "orders", "DESFLOW_RUN_ID": "r1"}
    assert child_environment(env, "r1", {}) == expected


@pytest.mark.parametrize("name", ["", "Shop", "-a", "a b", "a/b", "a" * 64, "shop\n"])
def test_a_name_outside_the_pattern_is_refused(name):
    with pytest.raises(Invalid):
        domain.check_name(name)


@pytest.mark.parametrize(
    "path",
    ["", "/etc/x", "../x", "a/../../x", "a//b", "a\\b", "C:x", ".env", "a/.git/x"]
    + ["__pycache__/a.pyc", "a.pyc", "a\0b", "."],
)
def test_a_file_that_could_leave_the_folder_is_refused(path):
    with pytest.raises(Invalid):
        domain.check_file(path)


def test_a_folder_has_exactly_one_entry_file():
    assert domain.entry_file(["steps.py", "main.py"]) == "main.py"
    with pytest.raises(Invalid, match="no main"):
        domain.entry_file(["other.yaml", "a/main.yaml"])
    with pytest.raises(Invalid, match="both"):
        domain.entry_file(["main.yaml", "main.py"])


@pytest.mark.parametrize(
    "sent, stored",
    [
        (["shop.yaml"], ["main.yaml"]),
        (["shop.yml"], ["main.yaml"]),
        (["shop.py"], ["main.py"]),
        (["main.py"], ["main.py"]),
        (["orders.csv"], ["orders.csv"]),
        (["models/shop.yaml"], ["models/shop.yaml"]),
        (["shop.yaml", "steps.py"], ["shop.yaml", "steps.py"]),
    ],
)
def test_a_single_file_is_stored_as_the_entry_file(sent, stored):
    files = {path: path.encode() for path in sent}
    named = domain.with_entry_name(files)
    assert list(named) == stored
    assert list(named.values()) == list(files.values())


@pytest.mark.parametrize(
    "path, given, stored",
    [
        (CURRENT, 2.0, 2),
        (CURRENT, None, None),
        ("S.service.a.mean", 200.5, 200.5),
        ("S.variables.open", False, False),
        ("S.variables.steps", [], []),
    ],
)
def test_a_value_is_converted_only_without_loss(path, given, stored):
    value = domain.check_params(PATHS, {path: given})[path]
    assert value == stored and type(value) is type(stored)


@pytest.mark.parametrize(
    "path, given",
    [
        (CURRENT, 2.7),
        (CURRENT, True),
        (CURRENT, "2"),
        ("S.service.a.mean", None),
        ("S.service.a.mean", float("inf")),
        ("S.service.a.mean", True),
        ("S.variables.open", "false"),
        ("S.variables.open", 1),
        ("S.variables.mode", 1),
        ("S.variables.steps", {"a": 1}),
        ("S.variables.missing", 1),
    ],
)
def test_a_value_of_the_wrong_type_is_refused_and_named(path, given):
    with pytest.raises(Invalid, match=path.replace(".", r"\.")):
        domain.check_params(PATHS, {path: given, CURRENT: given})


@pytest.mark.parametrize(
    "params, fits",
    [
        ({CURRENT: 5}, True),
        ({CURRENT: 6}, False),
        ({CURRENT: None}, False),
        ({MOST: 2}, False),
        ({MOST: 2, CURRENT: 2}, True),
        ({MOST: None, CURRENT: None}, True),
        ({MOST: 9, CURRENT: 9}, True),
    ],
)
def test_start_capacities_must_fit(params, fits):
    if fits:
        domain.check_capacities(PATHS, params)
    else:
        with pytest.raises(Invalid, match="above its max_cap"):
            domain.check_capacities(PATHS, params)


def test_start_values_are_ordered_so_no_capacity_is_above_its_limit():
    assert domain.start_order(PATHS, {MOST: 2, CURRENT: 2}) == [CURRENT, MOST]
    assert domain.start_order(PATHS, {CURRENT: 9, MOST: 9}) == [MOST, CURRENT]
    assert domain.start_order(PATHS, {CURRENT: 9, MOST: None}) == [MOST, CURRENT]
    assert domain.live_order([CURRENT, MOST]) == [MOST, CURRENT]


def test_a_run_that_does_not_move_is_shown_as_not_responding():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def since(status, started, stepped=None, closing=False):
        run = {
            "status": status,
            "started_at": now - timedelta(seconds=started),
            "last_step_at": stepped and now - timedelta(seconds=stepped),
        }
        found = domain.not_responding_since(run, now, closing)
        return found and (now - found).total_seconds()

    assert since("running", 100, 31) == 31
    assert since("running", 100, 29) is None
    assert since("running", 100, 31, closing=True) is None
    assert since("starting", 61) == 61
    assert since("starting", 59) is None
    assert since("stopping", 100, 99) is None


def test_how_a_run_ended():
    assert domain.end_status(0, False, True) == "finished"
    assert domain.end_status(0, False, False) == "failed"
    assert domain.end_status(0, True, False) == "stopped"
    assert domain.end_status(1, True, True) == "failed"
    assert domain.end_status(None, False, True) == "failed"
