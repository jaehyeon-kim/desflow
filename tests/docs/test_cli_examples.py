"""`desflow examples` lists every example and downloads it at the installed release.

Downloads are served from the repository's own examples/ folder, so the tests need
no network and check that what a reader gets is what the repository holds.
"""

import urllib.error
from pathlib import Path
from unittest import mock

import pytest
from typer.testing import CliRunner

from desflow import examples
from desflow.cli import app

ROOT = Path(__file__).resolve().parents[2]
EXAMPLES_DIR = ROOT / "examples"
runner = CliRunner()


def _local_fetch(url):
    """Serves a raw.githubusercontent.com URL from the local examples/ folder."""
    path = url.split("/examples/", 1)[1]
    return (EXAMPLES_DIR / path).read_bytes()


def test_every_example_file_is_listed():
    """A new example file that the command cannot download, or a listed file that is
    missing, fails here."""
    listed = {
        p
        for e in examples.EXAMPLES.values()
        for p in [x for paths in e.files.values() for x in paths] + e.shared
    }
    # The gallery and the generator examples are not downloaded with `desflow examples
    # get`: test_yaml_examples.py checks that each gallery example has its three files
    # and a test, and test_generator_examples.py runs the files of each generator kind.
    # `openenv` is a project of its own, which test_openenv_example.py checks
    on_disk = {
        str(p.relative_to(EXAMPLES_DIR))
        for p in EXAMPLES_DIR.rglob("*")
        if p.suffix in (".py", ".yaml", ".csv")
        and "__pycache__" not in p.parts
        and p.relative_to(EXAMPLES_DIR).parts[0]
        not in ("gallery", "generators", "openenv")
    }
    assert on_disk == listed


@pytest.mark.parametrize(
    "version,ref",
    [("0.17.0", "v0.17.0"), ("1.2.3", "v1.2.3"), ("0.0.0-dev", "main"), ("", "main")],
)
def test_release_ref(version, ref):
    assert examples.release_ref(version) == ref


def test_list_names_every_example():
    result = runner.invoke(app, ["examples"])
    assert result.exit_code == 0
    for name in examples.EXAMPLES:
        assert name in result.output
    # Every description starts in one column, however long the names
    lines = result.output.splitlines()[: len(examples.EXAMPLES)]
    starts = {
        len(line) - len(line.split(maxsplit=1)[1]) for line in lines if line.strip()
    }
    assert len(starts) == 1, lines


def test_get_writes_each_version_in_its_folder(tmp_path):
    with mock.patch.object(examples, "_fetch", side_effect=_local_fetch):
        result = runner.invoke(
            app, ["examples", "get", "related-records", "--dest", str(tmp_path)]
        )
    assert result.exit_code == 0, result.output
    yaml_dir = tmp_path / "related-records" / "yaml"
    assert (yaml_dir / "postgres_orders.yaml").read_bytes() == (
        EXAMPLES_DIR / "yaml/advanced/postgres_orders.yaml"
    ).read_bytes()
    assert (yaml_dir / "postgres_orders_logic.py").is_file()
    assert (tmp_path / "related-records/builder/postgres_orders_example.py").is_file()
    assert (tmp_path / "related-records/low-level/postgres_orders_example.py").is_file()
    assert "odctl up postgres" in result.output


@pytest.mark.parametrize(
    "dest,folder,shown",
    [
        (None, "", "experiment/builder"),
        ("shop", "shop/", "shop/experiment/builder"),
        # A folder with a space is quoted, so the pasted command still works
        ("my shop", "my shop/", "'my shop/experiment/builder'"),
    ],
)
def test_the_run_hint_names_the_folder_the_files_went_to(
    tmp_path, monkeypatch, dest, folder, shown
):
    monkeypatch.chdir(tmp_path)
    extra = ["--dest", dest] if dest else []
    with mock.patch.object(examples, "_fetch", side_effect=_local_fetch):
        result = runner.invoke(
            app, ["examples", "get", "experiment", "--api", "builder", *extra]
        )
    assert result.exit_code == 0, result.output
    hint = f"cd {shown} && python experiment_example.py"
    assert f"Run the builder version: {hint}" in result.output
    assert (tmp_path / f"{folder}experiment/builder/experiment_example.py").is_file()


def test_get_one_version_and_shared_files(tmp_path):
    with mock.patch.object(examples, "_fetch", side_effect=_local_fetch):
        result = runner.invoke(
            app,
            ["examples", "get", "kafka", "--api", "low-level", "--dest", str(tmp_path)],
        )
    assert result.exit_code == 0, result.output
    written = sorted(
        str(p.relative_to(tmp_path)) for p in tmp_path.rglob("*") if p.is_file()
    )
    assert written == ["kafka/kafka_dashboard.py", "kafka/low-level/kafka_example.py"]


def test_get_refuses_to_overwrite_without_force(tmp_path):
    with mock.patch.object(examples, "_fetch", side_effect=_local_fetch):
        runner.invoke(app, ["examples", "get", "local", "--dest", str(tmp_path)])
        again = runner.invoke(
            app, ["examples", "get", "local", "--dest", str(tmp_path)]
        )
        forced = runner.invoke(
            app, ["examples", "get", "local", "--dest", str(tmp_path), "--force"]
        )
    assert again.exit_code == 1 and "--force" in again.output
    assert forced.exit_code == 0


def test_a_missing_file_writes_nothing(tmp_path):
    error = urllib.error.HTTPError("u", 404, "Not Found", None, None)
    get = ["examples", "get", "local", "--dest", str(tmp_path)]
    with mock.patch.object(examples, "_fetch", side_effect=error):
        result = runner.invoke(app, get)
        on_main = runner.invoke(app, [*get, "--ref", "main"])
    assert result.exit_code == 1 and "--ref main" in result.output
    # main has nothing more to offer, so a failure there does not suggest it
    assert on_main.exit_code == 1 and "--ref main" not in on_main.output
    assert not any(tmp_path.rglob("*.py"))


def test_a_tag_that_is_not_published_is_named(tmp_path):
    """A 404 at a tag that has no files at all says the tag is not published yet;
    one at a tag that exists says the example came after that release."""

    def tag_exists(url):
        if url.endswith("/pyproject.toml"):
            return b"[project]\n"
        raise urllib.error.HTTPError(url, 404, "Not Found", None, None)

    error = urllib.error.HTTPError("u", 404, "Not Found", None, None)
    get = ["examples", "get", "local", "--dest", str(tmp_path), "--ref", "v9.9.9"]
    with mock.patch.object(examples, "_fetch", side_effect=error):
        unpublished = runner.invoke(app, get)
    with mock.patch.object(examples, "_fetch", side_effect=tag_exists):
        added_later = runner.invoke(app, get)
    assert "The tag v9.9.9 of this version is not published yet" in unpublished.output
    assert "added after this release" not in unpublished.output
    assert "An example added after this release is not at v9.9.9" in added_later.output
    assert "--ref main" in unpublished.output and "--ref main" in added_later.output


@pytest.mark.parametrize("code", [403, 503])
def test_a_refusal_or_outage_is_not_read_as_a_missing_tag(tmp_path, code):
    """A 403 rate limit or a 503 says the service failed and a retry may work; it
    neither says the tag is unpublished nor sends the user to main."""

    def missing_file(url):
        status = 404 if url.endswith("/local.yaml") else code
        raise urllib.error.HTTPError(url, status, "x", None, None)

    get = ["examples", "get", "local", "--dest", str(tmp_path), "--ref", "v9.9.9"]
    with mock.patch.object(examples, "_fetch", side_effect=missing_file):
        tag_check_failed = runner.invoke(app, get)
    with mock.patch.object(
        examples,
        "_fetch",
        side_effect=urllib.error.HTTPError("u", code, "x", None, None),
    ):
        download_failed = runner.invoke(app, get)
    for result in (tag_check_failed, download_failed):
        assert result.exit_code == 1
        assert "not published yet" not in result.output
        assert "--ref main" not in result.output
        assert "a retry may work" in " ".join(result.output.split())


def test_unknown_example_is_refused():
    result = runner.invoke(app, ["examples", "get", "nope"])
    assert result.exit_code != 0


def test_a_second_version_shares_the_files_already_there(tmp_path):
    """A shared file already downloaded and unchanged is left as it is, so a second
    version downloads into the same folder; one that was changed is refused."""
    get = ["examples", "get", "kafka", "--dest", str(tmp_path), "--api"]
    with mock.patch.object(examples, "_fetch", side_effect=_local_fetch):
        first = runner.invoke(app, [*get, "yaml"])
        second = runner.invoke(app, [*get, "low-level"])
        (tmp_path / "kafka" / "kafka_dashboard.py").write_text("# changed\n")
        third = runner.invoke(app, [*get, "builder"])
    assert first.exit_code == 0, first.output
    assert second.exit_code == 0, second.output
    assert (tmp_path / "kafka" / "low-level" / "kafka_example.py").is_file()
    assert third.exit_code == 1 and "kafka_dashboard.py" in third.output
    assert not (tmp_path / "kafka" / "builder").exists()
