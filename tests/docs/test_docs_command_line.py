"""Every command on the Command Line pages runs, in order, in one folder.

The pages show `desflow` commands in bash blocks, and scripts/record_blocks.py shows
what each prints. This test runs each command as its page gives it, in a new folder,
with `desflow examples get` served from this repository's examples/ folder, so no
network is needed. It also checks the numbers the page reads from the output.
"""

import json
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from unittest import mock

from typer.testing import CliRunner

from desflow import examples
from desflow.cli import app
from desflow.split.job import run_job

ROOT = Path(__file__).resolve().parents[2]
PAGES = ROOT / "docs" / "cli"
# A page may use what an earlier one downloaded or wrote
ORDER = (
    "examples",
    "check",
    "test",
    "explain",
    "run",
    "profile",
    "warmup",
    "experiment",
    "report",
    "fit",
    "dist",
    "discover",
    "compare",
    "payload",
    "schema",
    "mcp",
    "serve",
    "worker",
    "clean",
)
NO_COMMANDS = {"index", "remote"}
_SHOP = "experiment/yaml/experiment_shop.yaml"
_BASH = re.compile(r"^( *)```bash\n(.*?)\n\1```$", re.S | re.M)
# The files that the pages ask the reader to save
SHOP = ROOT / "docs" / "snippets" / "cli"


_WORKER = {
    "DESFLOW_DATABASE_URL": "postgresql://user@localhost/none",
    "DESFLOW_STORAGE_URI": "file:///tmp/none",
}


def _fetch(url):
    """The file a download URL names, from this repository's examples/ folder."""
    return (ROOT / "examples" / url.split("/examples/", 1)[1]).read_bytes()


def _commands():
    """Each command line of the pages' bash blocks, in the order of the pages."""
    assert {page.stem for page in PAGES.glob("*.md")} == NO_COMMANDS | {*ORDER}
    pages = [(PAGES / f"{name}.md").read_text(encoding="utf-8") for name in ORDER]
    text = "\n".join(pages)
    return [
        line.strip()
        for _, block in _BASH.findall(text)
        # A Quick Start installs desflow. test_docs_quick_starts.py checks those
        if "# 1. Install" not in block
        for line in block.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def _watch_once(*args, **kwargs):
    """A stand-in for `watchfiles.watch` that sees no change, so `--watch` runs the
    file once and ends, where the real one waits for an edit until Ctrl+C."""
    return iter([])


def _one_part(job, index, url, name, seed, before):
    """A stand-in for one part of a job, whose others would be on other computers. All
    parts run here."""
    assert (index, url, name) == (0, "redis://store:6379", "january")
    return job, run_job(job, before)[index]


def _python(line):
    """Runs a Python script of a page as its command line does."""
    script, _, target = line.removesuffix(" | head -5").partition(" > ")
    done = subprocess.run(
        [sys.executable, script.removeprefix("python ")], capture_output=True, text=True
    )
    assert done.returncode == 0, f"{line}\n{done.stderr}"
    if target:
        Path(target).write_text(done.stdout, "utf-8")
    return done.stdout


def test_every_command_on_the_page_runs(tmp_path, monkeypatch, caplog):
    monkeypatch.chdir(tmp_path)
    for name in ("shop.py", "shop_low_level.py", "tests.yaml", "experiment.yaml"):
        shutil.copy(SHOP / name, name)
    shutil.copy(SHOP / "experiment_low_level.yaml", "experiment_low_level.yaml")
    # `desflow clean` reads the server's folder, and `desflow serve` and `desflow
    # worker` would not end
    monkeypatch.setenv("DESFLOW_WORK_DIR", str(tmp_path / "server"))
    monkeypatch.setattr("desflow.server.app.serve", lambda settings: None)
    monkeypatch.setattr("desflow.server.worker.work", lambda settings: None)
    # The page asks the reader to save its small shop as shop.yaml
    check = (PAGES / "check.md").read_text("utf-8")
    assert 'title="docs/snippets/yaml/command_line_shop.yaml"' in check
    shutil.copy(ROOT / "docs/snippets/yaml/command_line_shop.yaml", "shop.yaml")
    # The tuning example uses the shop of Queues and Capacity
    shutil.copy(
        ROOT / "docs/snippets/yaml/queues_and_capacity.yaml", "queues_and_capacity.yaml"
    )
    shutil.copy(ROOT / "docs/snippets/tutorials/queues_and_capacity.py", tmp_path)
    # The section on splits shows the model of the page about them
    shutil.copy(ROOT / "docs/snippets/yaml/own_packers.yaml", "own_packers.yaml")
    for name in ("own_packers.py", "own_packers_low_level.py"):
        shutil.copy(ROOT / "docs/snippets/guides" / name, name)
    monkeypatch.setattr("desflow.split.store.run_in_store", _one_part)
    # `desflow profile` measures a month, which this test shortens to two days
    monkeypatch.setattr("desflow.cli.profile._LEAST_WORK", 0.0)
    # The section on event logs shows or links these files
    for name in ("packing.csv", "pools.yaml", "orders.jsonocel"):
        shutil.copy(ROOT / "docs/snippets/guides" / name, name)
    shutil.copy(ROOT / "docs/assets/data/shop_log.csv", "shop_log.csv")
    # It links the guides that show these
    shutil.copy(ROOT / "docs/snippets/yaml/packing_line.yaml", "packing_line.yaml")
    for name in ("order_records.jsonl", "order.schema.json"):
        shutil.copy(ROOT / "docs/snippets/guides" / name, name)
    outputs = {}
    commands = _commands()
    assert commands, "the page shows no commands"
    with mock.patch.object(examples, "_fetch", side_effect=_fetch):
        for line in commands:
            if line.startswith("python "):
                outputs[line] = _python(line)
                continue
            # A shell runs the brackets, so that only the owner can read the file
            command = line.removeprefix("(umask 077; set -C; ")
            words = shlex.split(command if command == line else command[:-1])
            if words[1] == "profile":
                if "--store" in words:
                    continue  # its runs are processes, which need a Redis
                words = [word.replace("30 days", "2 days") for word in words]
            target = None
            if ">" in words:
                words, target = words[: words.index(">")], words[words.index(">") + 1]
            assert words[0] == "desflow", line
            with mock.patch("watchfiles.watch", _watch_once):
                # A worker needs PostgreSQL, which the other commands go without
                env = _WORKER if words[1] == "worker" else None
                result = CliRunner().invoke(app, words[1:], env=env)
            assert result.exit_code == 0, f"{line}\n{result.output}"
            if target:
                Path(target.removeprefix("~/")).write_text(result.stdout, "utf-8")
            outputs[line] = result.stdout

    def output(start):
        return next(text for line, text in outputs.items() if line.startswith(start))

    # The numbers the page reads from each output
    dest = output("desflow examples get experiment --api builder --dest shop")
    assert "cd shop/experiment/builder && python experiment_example.py" in dest
    explain = output("desflow explain")
    assert output("desflow explain shop.py") == explain
    aimed = output("desflow explain queues_and_capacity.yaml --target")
    assert "utilisation 1.35, at least 1.2" in aimed
    assert output("desflow explain queues_and_capacity.py --target") == aimed
    # The three forms print the same first records
    first = [
        [
            {k: v for k, v in json.loads(line).items() if k != "timestamp"}
            for line in output(start).splitlines()[:5]
        ]
        for start in (
            "desflow run experiment/yaml/experiment_shop.yaml --sample",
            "desflow run shop.py --sample",
            "desflow run shop_low_level.py --sample",
        )
    ]
    assert len(first[0]) == 5
    assert first[0] == first[1] == first[2]
    for name in ("shop.py", "shop_low_level.py"):
        assert f"ok {name} (sim_id Shop)" in output(f"desflow check {name}")
        assert "ok tests.yaml: two packers" in output(f"desflow test {name}")
        # Every study command prints for a Python file what it prints for the YAML
        for line, text in outputs.items():
            if line.startswith(("desflow run ", "desflow warmup ")) and _SHOP in line:
                if "--sample" not in line and "--stdout" not in line:
                    same = outputs[line.replace(_SHOP, name)]
                    assert same.replace(name, _SHOP) == text, line
    assert re.search(r"\| packers\s+\|\s+0\.4 \|\s+0\.25 \| 2 \|\s+0\.8 \|", explain)
    assert re.search(r"\|\s+1 \|\s+1\.6 \| UNSTABLE", explain)
    replications = output("desflow run experiment/yaml/experiment_shop.yaml --rep")
    assert re.search(r"tasks\.pack\.wait_mean\s+10\s+4\.354\s+0\.5143", replications)
    assert re.search(r"utilization_avg\s+10\s+80\.17", replications)
    verify = output("desflow explain experiment/yaml/experiment_shop.yaml --verify")
    assert re.search(r"utilization\s+\|\s+0\.8 \|\s+0\.8017 \|.*agrees", verify)
    assert re.search(r"throughput\s+\|\s+0\.4 \|\s+0\.3992 \|.*agrees", verify)
    assert re.search(r"\| pack\s+\| wait\s+\|\s+- \|\s+4\.354 \|", verify)
    assert output("desflow explain shop.py --verify") == verify
    assert "utilisation 0.9 at a request every 2.22 seconds" in verify
    measure = output(next(line for line in outputs if "--level 0.99" in line))
    assert re.search(r"tasks\.pack\.wait_mean\s+10\s+4\.354\s+0\.7389", measure)
    summary = json.loads((tmp_path / "results/summary.json").read_text("utf-8"))
    [wait] = [r for r in summary["summary"] if r["statistic"] == "tasks.pack.wait_mean"]
    assert (round(wait["mean"], 3), round(wait["low"], 2), round(wait["high"], 3)) == (
        *(4.354, 3.84, 4.869),
    )
    records = (tmp_path / "records.jsonl").read_text("utf-8").splitlines()
    last = json.loads(records[-1])
    assert (last["sim_ts"], last["key"]) == (20.502310430365075, "orders-7")
    assert last["value"] == {"event_type": "order_packed"}
    for file in ("experiment/yaml", "experiment.yaml", "experiment_low_level.yaml"):
        assert "checked 0.5816" in output(f"desflow experiment {file}")
    fit = output("desflow fit fitting/")
    assert re.search(r"triangular \*\s+fitted\s+56\.68", fit)
    assert re.search(r"gamma\s+fitted\s+56\.79", fit)
    options = output(next(line for line in outputs if "--bins 8" in line))
    assert "edges: 9 numbers, counts: 8 numbers" in options
    assert re.search(r"gamma .*can draw above the upper bound 10", options)
    assert "triangular" in (tmp_path / "fitting/yaml/packing_fit.yaml").read_text()
    assert "shape 9.63671, scale 0.155655" in output("desflow dist")
    assert "mean 2.5, std 2.5" in output("desflow dist exponential")
    assert "mean 1.53, std 0.481785" in output("desflow dist triangular")
    schema = json.loads((tmp_path / "blueprint.schema.json").read_text("utf-8"))
    assert "simulation" in schema["properties"]
    # Model an Event Log
    kept = (tmp_path / "workers.md").read_text("utf-8")
    assert kept.count("keeps a number of units") == 2
    found = (tmp_path / "open.md").read_text("utf-8")
    assert "The run starts with 9 open cases." in found
    items = (tmp_path / "by_order.md").read_text("utf-8")
    assert "4 cases have 2 on average, from 1 to 3." in items
    rows = [line for line in found.splitlines() if line.startswith("| orders-")]
    assert len(rows) == 9
    for line in ("seq(Receive, item, Ship)", "seq(Pick, Wrap)"):
        assert line in items
    # The seconds depend on the computer, and the lines do not
    assert "%  event loop" in output("desflow profile shop.py")
    for form in ("own_packers.yaml", "own_packers.py", "own_packers_low_level.py"):
        split = output(f"desflow profile {form} --split 4")
        assert "s  a perfect 4th of the work" in split
        assert "s  the split" in split
    # Check a File Before You Run It
    assert "ok shop.yaml (sim_id Shop)" in output("desflow check shop.yaml\n"[:-1])
    two = output("desflow check shop.yaml experiment")
    assert "ok shop.yaml (sim_id Shop)" in two
    assert "ok experiment/yaml/experiment_shop.yaml (sim_id Shop)" in two
    # The experiment's shop has no `until`, so check warns, and still says ok
    caplog.clear()
    with caplog.at_level("WARNING", logger="desflow.blueprint.build"):
        warned = CliRunner().invoke(
            app, ["check", "experiment/yaml/experiment_shop.yaml"]
        )
    assert warned.exit_code == 0
    assert "the run has no end" in caplog.text
    assert "ok shop.yaml: two packers" in output("desflow test shop.yaml\n"[:-1])
    assert "ok shop.yaml: two packers" in output("desflow test shop.yaml --fix")
    assert "http://127.0.0.1:8090" in output("desflow serve")
    assert "No run ended" in output("desflow clean --before 30d --dry-run")
    assert "mean 4, std 3.4641" in output("desflow dist geometric")
    # Model an Event Log
    assert "| noise | 0.2 | 0.1 |" in (tmp_path / "found.md").read_text("utf-8")
    assert "| order_placed | channel | category |" in output("desflow payload order_r")
    assert "| order | order_id | UUID |" in output("desflow payload order.sch")
