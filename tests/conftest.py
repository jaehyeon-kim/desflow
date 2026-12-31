import asyncio
import faulthandler
import logging
import os
import queue
import sys
import threading
import time
import warnings
from pathlib import Path

import pytest
import yaml

from desflow.core.environment import DynamicRealtimeEnvironment
from desflow.models.params import CapacityConfig, DistributionConfig, SimParameter


# The most memory one test process may use. An endless run that keeps its records once
# filled a 64 GB machine.
_MEMORY_LIMIT = 4 * 1024**3


def _watch_memory(output):
    """Ends the process, with the stacks of its threads, when it passes the limit."""
    import resource

    # ru_maxrss is in bytes on macOS and in KiB on Linux
    unit = 1 if sys.platform == "darwin" else 1024
    while resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * unit < _MEMORY_LIMIT:
        time.sleep(0.5)
    print("a test used more than 4 GB, see _MEMORY_LIMIT", file=output, flush=True)
    faulthandler.dump_traceback(output)
    os._exit(1)


def pytest_addoption(parser):
    parser.addoption(
        "--every-model",
        action="store_true",
        help="run the tests marked every_model on every model, not only on those of "
        "tests/small_set.yaml",
    )
    parser.addoption(
        "--every-original",
        action="store_true",
        help="run the tests marked originals on every known case, not only on those of "
        "tests/small_set.yaml",
    )


def pytest_configure(config):
    """Starts the watch of the memory. Windows has no `resource` module."""
    if sys.platform != "win32":
        # A copy, because pytest replaces the standard error of a test
        output = os.fdopen(os.dup(2), "w")
        threading.Thread(target=_watch_memory, args=(output,), daemon=True).start()


# The module path when the first test of this process starts
_MODULE_PATH: list[str] = []


def _keep_module_path(when):
    """Puts back what `sys.path` has lost, and names the test in a warning."""
    lost = [entry for entry in _MODULE_PATH if entry not in sys.path]
    if lost:
        sys.path.extend(lost)
        warnings.warn(f"sys.path had lost {lost} {when}", stacklevel=2)


@pytest.fixture(autouse=True)
def keep_the_module_path(request):
    """
    Lets each test find the installed packages, whatever ran before it in the process.

    In one CI run a process lost them, and 12 tests failed that had nothing to do with it.
    """
    if not _MODULE_PATH:
        _MODULE_PATH.extend(sys.path)
    _keep_module_path(f"before {request.node.nodeid}")
    yield
    _keep_module_path(f"in {request.node.nodeid}")


@pytest.fixture(autouse=True)
def restore_desflow_log_level():
    """
    Puts the levels of `desflow` and its child loggers back after each test.

    Several doc snippets and examples quieten a logger with, for example,
    `logging.getLogger("desflow").setLevel(logging.WARNING)` when imported. The docs
    tests import them in the worker's process, and without this a later test that
    reads INFO records with caplog finds none.
    """

    def levels():
        return {
            name: logger.level
            for name, logger in logging.Logger.manager.loggerDict.items()
            if (name == "desflow" or name.startswith("desflow."))
            and isinstance(logger, logging.Logger)
        }

    before = levels()
    yield
    for name in levels():
        logging.getLogger(name).setLevel(before.get(name, logging.NOTSET))


@pytest.fixture
def registry_transport(monkeypatch):
    """
    Returns `install(handler)`, which sends the requests of every `httpx.Client`
    built afterwards to `handler` through `httpx.MockTransport`.

    `ConfluentAvroSerializer` and `ConfluentAvroDeserializer` take no transport, so a
    test installs its fake registry before it builds one. `install` returns the
    transport.
    """
    import httpx

    real_client = httpx.Client

    def install(handler):
        transport = httpx.MockTransport(handler)

        def client(**kwargs):
            return real_client(**{**kwargs, "transport": transport})

        monkeypatch.setattr(httpx, "Client", client)
        return transport

    return install


@pytest.fixture
def run_until():
    """
    Runs a coroutine as a task until `done()` is true, then cancels it.

    Egress tests used to cancel after a fixed sleep, which a slow CI runner can
    outlast before the first write. Waiting on the result itself, with a time limit,
    removes that race; the test's own assertions then report what went wrong.
    """

    async def _run(coro, done, timeout=5.0):
        task = asyncio.create_task(coro)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while not done() and loop.time() < deadline:
            await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    return _run


@pytest.fixture
def env():
    """Provides a fresh standard SimPy environment for each test."""
    return DynamicRealtimeEnvironment(factor=0.0)


@pytest.fixture
def registry(env):
    """Provides a SimulationRegistry attached to the test environment."""
    return env.registry


@pytest.fixture
def sample_params():
    """Provides a standard 'Shop' SimParameter set for testing."""
    return SimParameter(
        sim_id="Shop",
        arrival={
            "standard": DistributionConfig(dist="exponential", rate=1 / 10.0),
            "priority": DistributionConfig(dist="exponential", rate=1 / 50.0),
        },
        service={
            "setup": DistributionConfig(dist="normal", mean=2.0, std=0.5),
            "packing": DistributionConfig(dist="normal", mean=5.0, std=1.2),
        },
        resources={
            "packers": CapacityConfig(current_cap=2, max_cap=5),
            "operator": CapacityConfig(current_cap=1, max_cap=3),
        },
        containers={
            "tank1": CapacityConfig(current_cap=50.0, max_cap=100.0),
        },
        stores={
            "buffer1": CapacityConfig(current_cap=5, max_cap=10),
        },
    )


@pytest.fixture
def mock_ingress_queue():
    """
    Async Testing Fixtures

    Provides a thread-safe queue to simulate data arriving from Kafka/Redis.
    This is required for aiokafka and other async providers.
    """
    return queue.Queue()


@pytest.fixture
def mock_egress_queue():
    """
    Async Testing Fixtures

    Provides a thread-safe queue to simulate data stresming to Kafka/Redis.
    This is required for aiokafka and other async providers.
    """
    return queue.Queue()


class _MkDocsLoader(yaml.SafeLoader):
    """A safe loader that reads `!!python/name:` tags in mkdocs.yml as None."""


_MkDocsLoader.add_multi_constructor(
    "tag:yaml.org,2002:python/", lambda loader, suffix, node: None
)


@pytest.fixture
def mkdocs_nav():
    """The `nav` of mkdocs.yml, which a safe load refuses because of its Python tags."""
    text = (Path(__file__).resolve().parents[1] / "mkdocs.yml").read_text(
        encoding="utf-8"
    )
    return yaml.load(text, Loader=_MkDocsLoader)["nav"]


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    """
    Keeps the small set of models, and one share of the tests for parallel CI jobs.

    Without `--every-model`, a test marked `every_model` runs only on the models that
    `tests/small_set.yaml` lists (tests/small_set.py). With `--every-original`, those
    also marked `originals` still run on every known case.

    `TEST_SHARD=2/6` keeps the second of six shares, dealt by the times in
    `tests/durations.json` (tests/sharding.py). It runs last, after `-m` has
    deselected its tests, so the shares are even for the tests a job runs.
    `python scripts/test_durations.py <folder of JUnit files>` records the times
    again from a CI run.
    """
    import os

    from tests.sharding import keep_share
    from tests.small_set import model_of, small_set

    if not config.getoption("--every-model"):
        listed = {name for names in small_set().values() for name in names}
        every_original = config.getoption("--every-original")
        keep, leave = [], []
        for item in items:
            marked = item.get_closest_marker("every_model") is not None
            if every_original and item.get_closest_marker("originals") is not None:
                marked = False
            model = model_of(getattr(item, "callspec", None)) if marked else None
            (keep if model is None or model in listed else leave).append(item)
        config.hook.pytest_deselected(items=leave)
        items[:] = keep

    shard = os.environ.get("TEST_SHARD")
    if shard:
        keep_share(config, items, shard, Path(__file__).parent / "durations.json")
