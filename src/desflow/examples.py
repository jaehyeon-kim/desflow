"""The examples `desflow examples` lists and downloads.

The files are not shipped in the package. They are downloaded from GitHub at the tag
of the installed release, such as `v0.17.0`, so an example always matches the code it
runs on. A development install has no tag and downloads from `main`.
"""

import http.client
import shlex
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

RAW_URL = "https://raw.githubusercontent.com/jaehyeon-kim/desflow/{ref}/examples/{path}"
# A file every tag has, read to tell a tag that is not published from a missing file
TAG_URL = "https://raw.githubusercontent.com/jaehyeon-kim/desflow/{ref}/pyproject.toml"
APIS = ("yaml", "builder", "low-level")


@dataclass(frozen=True)
class Example:
    """One example: what it shows, what it needs, and its files for each API."""

    name: str
    title: str
    shows: str
    files: Dict[str, List[str]]  # API name to paths under examples/
    profile: Optional[str] = None  # the odctl profile it needs, if any
    extras: str = ""  # the desflow extras it needs
    shared: List[str] = field(default_factory=list)  # files every API version uses
    notes: List[str] = field(default_factory=list)  # printed after the run commands
    until_stopped: bool = False  # runs until Ctrl + C rather than ending on its own
    watch: Optional[str] = None  # a shared script run beside it in a second terminal
    watch_needs: str = ""  # the package that script needs beyond desflow
    # The YAML version's command when it is not `desflow run <file>`
    yaml_command: Optional[str] = None
    # The blueprint `desflow explain` reads before the run, where it names a bottleneck
    explain: Optional[str] = None


def _three(yaml: str, python: str, *yaml_helpers: str) -> Dict[str, List[str]]:
    return {
        "yaml": [f"yaml/{yaml}", *(f"yaml/{h}" for h in yaml_helpers)],
        "builder": [f"builder/{python}"],
        "low-level": [f"low-level/{python}"],
    }


def _simpy(*names: str) -> Dict[str, List[str]]:
    """The files of a port of SimPy's examples, under each API's `simpy/` folder; the
    first name is the version a run command names."""
    return {
        "yaml": [f"yaml/simpy/{name}.yaml" for name in names],
        "builder": [f"builder/simpy/{name}_example.py" for name in names],
        "low-level": [f"low-level/simpy/{name}_example.py" for name in names],
    }


EXAMPLES: Dict[str, Example] = {
    e.name: e
    for e in (
        Example(
            "local",
            "Local Simulation",
            "prints events and telemetry, with no container",
            _three("local.yaml", "local_example.py"),
        ),
        Example(
            "kafka",
            "Kafka Digital Twin",
            "takes updates from Kafka and publishes events and telemetry to Kafka",
            _three("kafka.yaml", "kafka_example.py"),
            profile="kafka-lite",
            extras="kafka",
            shared=["kafka_dashboard.py"],
            until_stopped=True,
            watch="kafka_dashboard.py",
            watch_needs="nicegui",
        ),
        Example(
            "parquet",
            "Fast-Forward to Parquet",
            "a week generated unpaced, written to Parquet",
            _three("parquet.yaml", "parquet_example.py"),
            explain="parquet.yaml",
            extras="parquet",
        ),
        Example(
            "iceberg",
            "Fast-Forward to Iceberg",
            "a day generated unpaced, appended to an Iceberg table",
            _three("iceberg.yaml", "iceberg_example.py"),
            explain="iceberg.yaml",
            profile="catalog",
            extras="iceberg",
        ),
        Example(
            "postgres",
            "PostgreSQL",
            "writes orders to PostgreSQL and takes updates from a table",
            _three("postgres.yaml", "postgres_example.py"),
            profile="postgres",
            extras="postgres",
            until_stopped=True,
        ),
        Example(
            "redis",
            "Redis",
            "writes to a Redis Stream and takes updates from Pub/Sub",
            _three("redis.yaml", "redis_example.py"),
            profile="valkey",
            extras="redis",
            until_stopped=True,
        ),
        Example(
            "backfill-live",
            "Parquet History, Kafka Live",
            "backdated history to Parquet, then live to Kafka",
            _three("backfill_live.yaml", "backfill_live_example.py"),
            explain="backfill_live.yaml",
            profile="kafka-lite",
            extras="kafka,parquet",
        ),
        Example(
            "stock",
            "Stock, Parcels and Express Orders",
            "packing takes stock and fills a parcel store; express orders go first",
            _three("stock.yaml", "stock_example.py"),
        ),
        Example(
            "flow",
            "A Flow of Tasks",
            "orders routed through pick, gift wrap, pack and ship, with rework",
            _three("flow.yaml", "flow_example.py"),
            explain="flow.yaml",
        ),
        Example(
            "measuring",
            "Measuring a Run",
            "built-in statistics after a warm-up, and ground truth for a fault",
            _three("measuring.yaml", "measuring_example.py"),
        ),
        Example(
            "patience",
            "Patience",
            "orders leave a queue after their own patience, and none join after the last collection",
            _three("patience.yaml", "patience_example.py"),
        ),
        Example(
            "open-orders",
            "Open Orders",
            "a run that starts with the orders in the shop now, and packers with names and speeds",
            _three("open_orders.yaml", "open_orders_example.py"),
        ),
        Example(
            "filtered-inventory",
            "Filtered Inventory",
            "couriers take only parcels for their own area, and leave without one after 20 seconds",
            _three("filtered_inventory.yaml", "filtered_inventory_example.py"),
        ),
        Example(
            "process-interaction",
            "Process Interaction",
            "a child flow, a failure handled by on_fail, and orders waiting for a courier's signal with a time limit",
            _three("process_interaction.yaml", "process_interaction_example.py"),
            explain="process_interaction.yaml",
        ),
        Example(
            "process-events",
            "Process Events",
            "a one-shot closing signal, a spawn after a delay, a subscribe, and an on: action that fires a signal from a payload",
            _three("process_events.yaml", "process_events_example.py"),
        ),
        Example(
            "loading-lane",
            "Loading Lane",
            "a lane of your own store type, a bin that fills up, a put that is not waited for, and a wait on how many carts are held outside the lane",
            {
                "yaml": [
                    "yaml/advanced/loading_lane.yaml",
                    "yaml/advanced/loading_lane_types.py",
                ],
                "builder": ["builder/loading_lane_example.py"],
                "low-level": ["low-level/loading_lane_example.py"],
            },
        ),
        Example(
            "interruptions",
            "Interruptions",
            "express orders preempt regular ones, and a fire drill interrupts packing; each resumes",
            _three("interruptions.yaml", "interruptions_example.py"),
        ),
        Example(
            "competing-resources",
            "Competing Resources",
            "orders keep the picker until they are on the bench, and gifts hold both in one order",
            _three("competing_resources.yaml", "competing_resources_example.py"),
        ),
        Example(
            "end-conditions",
            "End Conditions",
            "a drain after closing time, a stop when the boxes run out, and the counts of orders still in the shop",
            _three("end_conditions.yaml", "end_conditions_example.py"),
        ),
        Example(
            "breakdowns",
            "Breakdowns",
            "a packing station fails about once a minute, and the orders it stops resume after the repair",
            _three("breakdowns.yaml", "breakdowns_example.py"),
        ),
        Example(
            "changing-demand",
            "Changing Demand",
            "a rush of orders and a second packer for it, on a schedule",
            _three("changing_demand.yaml", "changing_demand_example.py"),
        ),
        Example(
            "faults",
            "Delivery Faults",
            "one sink receives records late, twice, damaged or not at all, beside a sink that receives each once",
            _three("faults.yaml", "faults_example.py"),
            extras="parquet",
        ),
        Example(
            "local-replay",
            "Local Replay",
            "the orders of a recorded morning, replayed from a CSV file at their times",
            _three("local_replay.yaml", "local_replay_example.py"),
            shared=["local_replay_orders.csv"],
        ),
        Example(
            "file",
            "File Steering",
            "changes the packers' capacity when you edit params.yaml, with no container",
            _three("file.yaml", "file_example.py"),
            shared=["params.yaml"],
        ),
        Example(
            "replications",
            "Replications",
            "one hour of the shop run 20 times, with the mean and interval of each statistic",
            _three("replications.yaml", "replications_example.py"),
            explain="replications.yaml",
            yaml_command="desflow run replications.yaml --replications 20",
        ),
        Example(
            "experiment",
            "An Experiment",
            "two designs of the shop compared with paired replications, a check, "
            "observed waits and a report",
            {
                "yaml": ["yaml/experiment.yaml", "yaml/experiment_shop.yaml"],
                "builder": ["builder/experiment_example.py"],
                "low-level": ["low-level/experiment_example.py"],
            },
            shared=["observed_waits.csv"],
            explain="experiment_shop.yaml",
            yaml_command="desflow experiment experiment.yaml",
        ),
        Example(
            "fitting",
            "Fitted Inputs",
            "the packing time fitted from 40 measured times, then loaded into the shop",
            _three("fitting.yaml", "fitting_example.py", "packing_fit.yaml"),
            extras="fit",
            shared=["packing_times.csv"],
            yaml_command="desflow fit ../packing_times.csv --column packing_seconds "
            "--lower 0 --out packing_fit.yaml && desflow run fitting.yaml",
        ),
        Example(
            "related-records",
            "Related Records",
            "orders and their line items, in two PostgreSQL tables",
            {
                "yaml": [
                    "yaml/advanced/postgres_orders.yaml",
                    "yaml/advanced/postgres_orders_logic.py",
                ],
                "builder": ["builder/postgres_orders_example.py"],
                "low-level": ["low-level/postgres_orders_example.py"],
            },
            profile="postgres",
            extras="postgres",
            until_stopped=True,
        ),
        # SimPy 4.1.2's own examples, written in desflow
        Example(
            "simpy-bank-renege",
            "Bank Renege",
            "SimPy's bank: customers who wait too long at the counter go away",
            _simpy("bank_renege"),
        ),
        Example(
            "simpy-carwash",
            "Carwash",
            "SimPy's carwash: cars keep a washing machine while the wash runs",
            _simpy("carwash"),
        ),
        Example(
            "simpy-machine-shop",
            "Machine Shop",
            "SimPy's machine shop: machines break down and preempt a repairman's other jobs",
            _simpy("machine_shop"),
        ),
        Example(
            "simpy-movie-renege",
            "Movie Renege",
            "SimPy's movie theatre: a sold-out movie sends its queue away",
            _simpy("movie_renege"),
        ),
        Example(
            "simpy-gas-station-refuel",
            "Gas Station Refueling",
            "SimPy's gas station: cars drain a tank that a tank truck refills",
            _simpy("gas_station_refuel"),
        ),
        Example(
            "simpy-process-communication",
            "Process Communication",
            "SimPy's pipes: messages through a store, one to one and broadcast",
            _simpy("process_communication", "process_communication_broadcast"),
        ),
        Example(
            "simpy-latency",
            "Event Latency",
            "SimPy's cable: each message reaches the receiver after a fixed delay",
            _simpy("latency"),
        ),
    )
}


def release_ref(version: str) -> str:
    """Returns the git ref an installed version's examples live at.

    Args:
        version: The installed version, such as `0.22.0`.

    Returns:
        str: The version's tag, such as `v0.22.0`, or `main` for a development build.
    """
    if not version or "dev" in version or version.startswith("0.0.0"):
        return "main"
    return f"v{version}"


def _fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=30) as response:  # noqa: S310 (fixed host)
        return response.read()


def _missing_hint(ref: str) -> str:
    """What to try when a file is not at `ref` (a 404): the tag itself may not be
    published yet, as for a version installed before its release, or the example was
    added after that release. Any other answer of the tag check says it failed."""
    try:
        _fetch(TAG_URL.format(ref=ref))
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            return (
                f" The check that the tag {ref} is published failed with {exc.code}; "
                f"a retry may work."
            )
        return f" The tag {ref} of this version is not published yet; try --ref main."
    except urllib.error.URLError:
        pass
    return f" An example added after this release is not at {ref}; try --ref main."


def download(
    example: Example, apis: List[str], dest: Path, ref: str, force: bool = False
) -> List[Path]:
    """Writes each API's files to `dest/<example>/<api>/`, and shared files beside them.

    Args:
        example: The example to download.
        apis: The versions to download: `yaml`, `builder` or `low-level`.
        dest: The folder to download into.
        ref: The git tag or branch to download from.
        force: True replaces files that are already there.

    Returns:
        List[Path]: The files written.

    Raises:
        FileExistsError: If a file is already there and `force` is not set. A shared
            file that is already there unchanged is kept, so versions share it.
        RuntimeError: If a file cannot be downloaded, naming the URL.
    """
    plan = []
    for api in apis:
        for path in example.files[api]:
            plan.append((path, dest / example.name / api / Path(path).name))
    shared = [(path, dest / example.name / Path(path).name) for path in example.shared]

    existing = [str(target) for _, target in plan if target.exists()]
    if existing and not force:
        raise FileExistsError(
            f"already there: {', '.join(existing)}. Use --force to replace them."
        )
    plan += shared

    # Everything is downloaded before anything is written, so a failure leaves no
    # half-copied example behind.
    contents = []
    for path, target in plan:
        url = RAW_URL.format(ref=ref, path=path)
        try:
            contents.append((target, _fetch(url)))
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                # The service refused or failed; the file may be there
                hint = " The service refused or failed; a retry may work."
            else:
                # main has every example, so nothing else to try
                hint = _missing_hint(ref) if ref != "main" else ""
            raise RuntimeError(
                f"could not download {url} ({exc.code}).{hint}"
            ) from None
        except urllib.error.URLError as exc:
            raise RuntimeError(f"could not reach {url}: {exc.reason}") from None
        except (OSError, http.client.HTTPException) as exc:
            # A read that times out or is cut off after the answer began
            raise RuntimeError(
                f"could not download {url}: {exc or type(exc).__name__}"
            ) from None
    # A shared file another version downloaded is kept when it is unchanged, so
    # versions can share a folder; one that differs is refused like any other
    shared_targets = {target for _, target in shared}
    contents = [
        (target, content)
        for target, content in contents
        if not (
            target in shared_targets
            and target.exists()
            and target.read_bytes() == content
        )
    ]
    changed = [
        str(target)
        for target, _ in contents
        if target in shared_targets and target.exists()
    ]
    if changed and not force:
        raise FileExistsError(
            f"already there, and changed: {', '.join(changed)}. Use --force to "
            f"replace them."
        )
    for target, content in contents:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    return [target for target, _ in contents]


def run_hint(example: Example, api: str, dest: Path = Path(".")) -> str:
    """Returns how to run one API's version of an example once it is downloaded.

    Args:
        example: The example.
        api: The version: `yaml`, `builder` or `low-level`.
        dest: The folder the example was downloaded into, as `download` took it.

    Returns:
        str: The command to run, from the folder the download ran in.
    """
    folder = (dest / example.name / api).as_posix()
    main_file = Path(example.files[api][0]).name
    command = (
        example.yaml_command or f"desflow run {main_file}"
        if api == "yaml"
        else f"python {main_file}"
    )
    # Quoted, so a folder such as "my shop" still works when pasted
    return f"cd {shlex.quote(folder)} && {command}"
