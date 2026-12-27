"""Every snippet file under docs/snippets/pages/ runs as a script.

The pages show copies of their sections, which test_docs_match_examples.py keeps equal
to the files. This test runs the files themselves, so the code on a page works.
Building a connector opens no connection, so no service is needed. The one exception
is the Iceberg REST catalog, which asks its server for settings when it is created,
so a stand-in replaces it.
"""

import asyncio
import logging
import queue
import runpy
from pathlib import Path
from unittest import mock

import pytest

from desflow import SimulationContext

ROOT = Path(__file__).resolve().parents[2]
PAGES = sorted((ROOT / "docs" / "snippets" / "pages").glob("*.py"))


def test_there_are_page_snippets():
    assert PAGES


@pytest.mark.parametrize("script", PAGES, ids=[p.name for p in PAGES])
def test_page_snippet_runs(script, monkeypatch, tmp_path):
    pytest.importorskip("pyiceberg")
    monkeypatch.chdir(tmp_path)  # files a snippet writes stay out of the repository
    monkeypatch.syspath_prepend(script.parent)  # as python <script> does
    with mock.patch("pyiceberg.catalog.rest.RestCatalog"):
        runpy.run_path(str(script), run_name="__main__")


def test_failures_print_what_the_page_says(capsys):
    """The Failures page quotes what its two runs print."""
    runpy.run_path(str(ROOT / "docs/snippets/pages/failures.py"), run_name="__main__")
    printed = capsys.readouterr().out.splitlines()
    assert printed == [
        "pack failed: after the cut-off",
        "closing failed: 5 boxes are missing",
    ]


def test_decisions_are_the_same_from_the_log(capsys):
    """The Decisions page: a function decides, and the `log` source of a second run gives
    the same answers. The source of one's own at the end gives them too."""
    runpy.run_path(str(ROOT / "docs/snippets/pages/decisions.py"), run_name="__main__")
    printed = capsys.readouterr().out.splitlines()
    verdicts = {"order-1": "accept", "order-2": "reject", "order-3": "accept"}
    assert printed == [
        *[f"{key}: {verdict}" for key, verdict in verdicts.items()],
        str([(key, verdict, "answer") for key, verdict in verdicts.items()]),
        str([(key, verdict, "log") for key, verdict in verdicts.items()]),
        str([(key, verdict, "answer") for key, verdict in verdicts.items()]),
    ]


def test_log_level_runs_log_no_info_line(caplog):
    """The Log Level section's `logging` line hides desflow's INFO lines in both
    runs."""
    caplog.set_level(logging.DEBUG)
    runpy.run_path(str(ROOT / "docs/snippets/pages/log_level.py"), run_name="__main__")
    desflow = [r for r in caplog.records if r.name.startswith("desflow")]
    assert not [r for r in desflow if r.levelno == logging.INFO]


def test_storage_backends_make_their_filesystems(monkeypatch, tmp_path):
    """The GCS and Azure mappings on the Egress page build the PyArrow classes they name."""
    from pyarrow import fs

    from desflow.connectors.egress.storage import _build_filesystem

    monkeypatch.chdir(tmp_path)  # the snippet makes the folder iceberg/ here
    namespace = runpy.run_path(str(ROOT / "docs/snippets/pages/storage_backends.py"))
    classes = [
        type(_build_filesystem(egress.filesystem, fs))
        for egress in [sink.provider for sink in namespace["cloud"]._sinks.egress]
    ]

    assert classes == [fs.GcsFileSystem, fs.AzureFileSystem]


class _Idle:
    """A sink that takes its batches and keeps nothing."""

    async def run(self, egress_queue):
        import asyncio

        try:
            while True:
                await asyncio.sleep(0.01)
        except asyncio.CancelledError:
            pass


def test_backfill_live_sinks_batch_alike_in_every_form():
    """The backfill-live page gives each sink its own batching; the blueprint, the
    builder and the low-level environment end with the same settings."""
    from desflow import DynamicRealtimeEnvironment, SimulationContext

    module = runpy.run_path(str(ROOT / "docs/snippets/pages/backfill_live.py"))
    blueprint = SimulationContext.from_yaml(
        ROOT / "docs/snippets/yaml_build/backfill_live_per_sink.yaml"
    )
    for app in (module["app"], blueprint):
        assert [sink.batch_size for sink in app._sinks.egress] == [200_000, 500]
        assert [sink.flush_interval for sink in app._sinks.egress] == [None, 1.0]
    env = DynamicRealtimeEnvironment(factor=0.0)
    # The sinks are stand-ins, so no broker is needed
    module["low_level_sinks"].__globals__.update(parquet=_Idle(), kafka=_Idle())
    module["low_level_sinks"](env)
    try:
        assert env.egress_batch_sizes == [200_000, 500]
        assert env.egress_flush_intervals == [1.0, 1.0]  # None takes the default
    finally:
        env.teardown()


# Builder scripts of a page that write a blueprint of the same page again
TWINS = [
    "families",
    "signal_actions",
    "stock_box_first",
    "task_endings",
    "wait_groups",
    "wait_when",
]


class _Kept:
    """An egress that keeps the event records it gets, without their wall-clock time."""

    def __init__(self):
        self.records = []

    async def run(self, egress_queue):
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.005)
                continue
            self.records += [
                {key: value for key, value in record.items() if key != "timestamp"}
                for record in batch
                if record["stream_type"] == "event"
            ]


@pytest.mark.parametrize("name", TWINS)
def test_builder_form_writes_the_records_of_the_blueprint(name):
    """The Builder tab of a page runs the same shop as its YAML tab."""
    blueprint = SimulationContext.from_yaml(ROOT / f"docs/snippets/yaml/{name}.yaml")
    script = runpy.run_path(str(ROOT / f"docs/snippets/pages/{name}.py"))["app"]
    records = []
    for app in (blueprint, script):
        kept = _Kept()
        app.add_egress(kept)
        app.run(until=60, on_unhandled_failure="continue")
        records.append(kept.records)
    assert records[0]
    assert records[1] == records[0]


def test_the_two_shops_of_which_form_give_the_same_values():
    """When to Use Which Form says that each part gives the same values in YAML and in
    Python, and that `desflow check` warns about two expressions of the file."""
    from desflow import InMemoryEgress
    from desflow.loading import load_context

    kept = InMemoryEgress(), InMemoryEgress()
    file = load_context(ROOT / "docs/snippets/yaml", "form_builder_fits.yaml")
    file.add_egress(kept[0]).run(until=6 * 86400)
    script = runpy.run_path(str(ROOT / "docs/snippets/pages/form_builder_fits.py"))
    script["build_shop"](kept[1]).run(until=6 * 86400)

    def values(sink):
        fields = ["plan_for_day", "shown", "recalled", "fee", "days", "points"]
        fields += ["temperature", "alarm", "product", "event_type"]
        fields += ["box", "carrier", "arrives_in"]
        rows = [
            (row["sim_ts"], *(str(row.get(name)) for name in fields))
            for row in sink.table().to_pylist()
            if row.get("status") not in ("queued", "started")
        ]
        return sorted(rows)

    found = values(kept[0])
    assert len(found) == 65 and found == values(kept[1])
    alarms = [row["alarm"] for row in kept[1].table().to_pylist()]
    assert alarms.count(True) >= 1


def test_check_warns_about_three_expressions_of_which_form(caplog):
    from desflow.blueprint.build import check

    with caplog.at_level(logging.WARNING):
        check(ROOT / "docs/snippets/yaml/form_builder_fits.yaml")
    assert sum("operations" in one.getMessage() for one in caplog.records) == 3
