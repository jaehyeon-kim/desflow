"""Full Files: the end of a page holds, complete, every file that a reader needs to go
through it.

That is each model shown above, each file that a command runs, each file of the
repository that the page links to, and the modules, data and included files that these
read. And every file made for these sections, in docs/snippets/full/, runs."""

import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_DOCS = _ROOT / "docs"
_FULL = _DOCS / "snippets" / "full"
_DESFLOW = shutil.which("desflow", path=str(Path(sys.executable).parent)) or "desflow"
# Release notes describe files, and a reader does not run them. The Home page shows one
# small shop whole. Speed Figures links to its model and to the benchmarks, which a reader
# runs in a clone of the repository
_PAGES = [
    page.relative_to(_DOCS).as_posix()
    for page in sorted(_DOCS.rglob("*.md"))
    if page.name not in ("changelog.md", "upgrading-to-1.0.md")
    and page != _DOCS / "index.md"
    and page != _DOCS / "reference" / "performance" / "speed-figures.md"
]

_FENCE = re.compile(r"(?m)^( *)```(\w+)([^\n]*)\n(.*?)^\1```", re.S)
_TITLE = re.compile(r'title="([^"]+)"')
_KINDS = r"(?:py|ya?ml|csv|jsonl|avsc|json|jsonocel|toml|proto)"
_NAMED = re.compile(rf"(?<![\w./<-])((?:[\w.-]+/)*[\w-]+\.{_KINDS})\b")
_LINKED = re.compile(
    rf"github\.com/jaehyeon-kim/desflow/blob/[^/]+/([\w./-]+\.{_KINDS})\b"
)
_MADE = re.compile(r"(?:-o|--output|--out|--table|>|--save|--summary)\s+([\w./-]+)")
# A file that a page saves or uploads under another name than its own
_SAVED_AS = {"shop.yaml": "command_line_shop.yaml", "main.yaml": "slow_orders.yaml"}
# Commands that read what a run wrote
_READS = re.compile(r"^\s*(?:head|tail|wc|grep|cat|sort|ls) .*$", re.M)
# `desflow examples get kafka` brings kafka.yaml and kafka_example.py
_FETCHED = re.compile(r"desflow examples get ([\w-]+)")
# A list of commands, the printed output of a program, and a part of a file of the
# reader's own project
_NOT_KEPT = (".sh", ".out", ".pre-commit-config.yaml")
# A file of the reader's own, which the page only names
_READERS_OWN = {
    # A path inside the package that the OpenEnv server serves
    "test-your-systems/openenv-environment.md": {"runtime.json"},
    # Downloads of the section, which each page links to, and what its commands wrote
    "build-a-model/build-from-your-data/fit-a-distribution.md": {
        "shop_log.csv",
        "applications_first.csv",
        "applications_rest.csv",
    },
    "build-a-model/build-from-your-data/discover-a-model.md": {
        "shop_log.csv",
        "loans_first.parquet",
        "loans_rest.parquet",
        "shop.yaml",
        "draft.yaml",
        "events.jsonl",
    },
    "build-a-model/when-things-happen/replay-recorded-arrivals.md": {"orders.csv"},
    "cli/fit.md": {"shop_log.csv"},
    "build-a-model/build-from-your-data/log-sources-and-formats.md": {
        "orders.jsonocel",
        "shop_log.csv",
    },
}


def _name(path):
    return path.rsplit("/", 1)[-1]


def _fences(text):
    """(language, title or "", body) of each code block."""
    for _, language, info, body in _FENCE.findall(text):
        title = _TITLE.search(info)
        yield language, title[1] if title else "", body


def _read_by(path):
    """The files beside `path` that it imports, includes or reads."""
    text = path.read_text(encoding="utf-8")
    found = set()
    if path.suffix == ".py":
        modules = re.findall(r"(?m)^\s*(?:from|import) ([\w.]+)", text)
        found |= {module.split(".")[0] + ".py" for module in modules}
    if path.suffix in (".yaml", ".yml"):
        # A comment may name the other forms of the model
        text = re.sub(r"(?m)^\s*#.*$", "", text)
        modules = re.findall(r"(?:!python|python:) ([\w.]+)", text)
        found |= {module.split(".")[0] + ".py" for module in modules}
        for name in re.findall(r"!include ([\w./${}:-]+)", text):
            # The default of a variable, or any file of the folder it chooses from
            name = re.sub(r"^\$\{\w+:-([^}]*)\}", r"\1", name)
            if "$" in name:
                folder = path.parent / name.split("$")[0]
                found |= {one.name for one in folder.glob("*.yaml")}
            else:
                found.add(name)
    found |= set(re.findall(rf"[\"' ({{\[]((?:[\w-]+/)*[\w-]+\.{_KINDS})\b", text))
    return {
        name
        for name in found
        if (path.parent / name).is_file() and path.parent / name != path
    }


@pytest.mark.parametrize("page", _PAGES)
def test_a_page_holds_every_file_a_reader_needs(page):
    text = (_DOCS / page).read_text(encoding="utf-8")
    above, _, section = text.partition("\n## Full Files\n")
    whole = {t for _, t, _ in _fences(section) if t and ":" not in t}
    names = {_name(title) for title in whole}
    # A report is what a run wrote
    shown = {
        title.split(":")[0]
        for language, title, _ in _fences(above)
        if title and language != "report"
    }
    missing = {
        f"{title}, which the page shows"
        for title in shown
        if not title.endswith(_NOT_KEPT) and title not in whole
    }
    commands = "\n".join(
        body
        for language, _, body in _fences(text)
        if language in ("bash", "sh", "console", "powershell")
    )
    written = {_name(name) for name in _MADE.findall(commands)}
    # protoc writes the module of a .proto file
    written |= {f"{name}_pb2.py" for name in re.findall(r"(\w+)\.proto\b", commands)}
    # A file that a flow or a workflow writes from its own text
    written |= set(re.findall(rf"(?m)^\s*([\w-]+\.{_KINDS}): \|$", text))
    for example in _FETCHED.findall(commands):
        written |= {f"{example}.yaml", f"{example}_example.py"}
    written |= _READERS_OWN.get(page, set())
    for why, found in (
        ("which a command names", _NAMED.findall(_READS.sub("", commands))),
        ("which the page links to", _LINKED.findall(text)),
    ):
        missing |= {
            f"{name}, {why}"
            for name in map(_name, found)
            if name not in names | written and _SAVED_AS.get(name) not in names
        }
    for title in whole:
        if (_ROOT / title).is_file():
            missing |= {
                f"{name}, which {_name(title)} reads"
                for name in _read_by(_ROOT / title)
                if _name(name) not in names | written
            }
    assert not missing, "Add to Full Files, complete: " + "; ".join(sorted(missing))


@pytest.mark.parametrize("page", _PAGES)
def test_the_folds_of_full_files_say_what_they_hold(page):
    """One fold is "Full files". Several have the name of the section they belong to."""
    text = (_DOCS / page).read_text(encoding="utf-8")
    if "\n## Full Files\n" not in text:
        return
    section = re.split(r"\n## ", text.split("\n## Full Files\n")[1])[0]
    folds = re.findall(r'(?m)^\?\?\?\+? \w+ "([^"]+)"', section)
    assert folds, "Full Files holds no fold"
    assert len(folds) == len(set(folds)), "two folds have one name"
    if len(folds) == 1:
        assert folds == ["Full files"]
    assert "One script for every step" not in folds


# --- the files of docs/snippets/full ---

# These connect to a service, or run in real time, so a test only loads them
_SERVICE = re.compile(
    r"Kafka|Redis|Postgres|Iceberg|Otlp|Http|S3\w*|endpoint_url|LocalIngress|"
    r"FileIngress|type: (?:kafka|Console_)|factor=1\b|psycopg|requests\."
)
# These show a failure on purpose: the command that fails, and its message
_FAILS = {
    "failures/unhandled.yaml": ("run", "5 boxes are missing"),
    "blueprints/blueprint_error.yaml": ("check", "does not set queue: priority"),
}
# These read their rows from a service when the model is built
_READS_SERVICE = re.compile(r"orders_to_|queried_orders|stored_orders")
# The file that an earlier script of the page writes
_FIRST = {
    "decisions/review_orders_log.py": "review_orders.py",
    "decisions/review_orders_log_low_level.py": "review_orders_low_level.py",
}


def _full(suffix):
    return [
        path.relative_to(_FULL).as_posix()
        for path in sorted(_FULL.rglob(f"*{suffix}"))
        if "__pycache__" not in path.parts
    ]


def _folder(name, target):
    """The files that a reader of the page has: those of its Full Files, in one folder."""
    title = f"docs/snippets/full/{name}"
    shutil.copy(_FULL / name, target)
    for page in _PAGES:
        text = (_DOCS / page).read_text(encoding="utf-8")
        if f'title="{title}' not in text:
            continue
        section = text.partition("\n## Full Files\n")[2]
        for _, other, _ in _fences(section):
            if other and ":" not in other and (_ROOT / other).is_file():
                if not (target / _name(other)).exists():
                    shutil.copy(_ROOT / other, target)
    return target


def _run(command, folder):
    return subprocess.run(
        command, cwd=folder, capture_output=True, text=True, timeout=300
    )


@pytest.mark.parametrize("name", _full(".py"))
def test_each_python_file_of_full_files_runs(name, tmp_path):
    folder = _folder(name, tmp_path)
    if _READS_SERVICE.search(name):
        compile((_FULL / name).read_text(encoding="utf-8"), name, "exec")
        return
    if name in _FIRST:
        first = _run([sys.executable, _FIRST[name]], folder)
        (folder / "review_orders_log.jsonl").write_text(first.stdout, encoding="utf-8")
    if _SERVICE.search((_FULL / name).read_text(encoding="utf-8")):
        # Everything but the run itself: the imports, the model and its connectors
        load = (
            "import runpy, desflow as d; "
            "d.SimulationContext.run = lambda *a, **k: None; "
            "d.DynamicRealtimeEnvironment.run = lambda *a, **k: None; "
            f"runpy.run_path({_name(name)!r}, run_name='loaded')"
        )
        command = [sys.executable, "-c", load]
    else:
        command = [sys.executable, _name(name)]
    done = _run(command, folder)
    assert done.returncode == 0, (done.stdout + done.stderr)[-1500:]


@pytest.mark.parametrize("name", _full(".yaml"))
def test_each_blueprint_of_full_files_runs(name, tmp_path):
    text = (_FULL / name).read_text(encoding="utf-8")
    if not re.search(r"(?m)^simulation:", text):
        pytest.skip("not a blueprint")
    folder = _folder(name, tmp_path)
    commands = {"check": [_DESFLOW, "check", _name(name)]}
    if name in _FAILS:
        commands["run"] = [_DESFLOW, "run", _name(name)]
    elif not _READS_SERVICE.search(name):
        commands["run"] = [_DESFLOW, "run", _name(name), "--sample", "5"]
    for step, command in commands.items():
        done = _run(command, folder)
        said = done.stdout + done.stderr
        if _FAILS.get(name, ("", ""))[0] == step:
            assert done.returncode == 1 and _FAILS[name][1] in said, said[-1500:]
            return
        assert done.returncode == 0, said[-1500:]
