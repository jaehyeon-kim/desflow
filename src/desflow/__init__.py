"""
desflow: SimPy simulations that can be changed while they run.

A run writes its events and statistics to sinks, such as Kafka, Redis, Parquet and S3.
`SimulationContext` declares the parts of a model and runs it.

Standard Usage Example:
    from desflow import SimulationContext, ConsoleEgress

    app = (
        SimulationContext(sim_id="Shop", factor=1.0)
        .add_resource("packers", current_cap=1, max_cap=1)
        .add_arrival("orders", dist="exponential", rate=2.0)
        .add_service("packing", dist="normal", mean=1.0)
        .add_egress(ConsoleEgress())
    )

    @app.arrival_loop("orders")
    def order_generator(context):
        order_id = 0
        while True:
            entity = yield context.wait_for_arrival("orders")
            context.spawn(pack_order(order_id, entity=entity))
            order_id += 1

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(order_id):
        return {"order_id": order_id}

    app.run(until=10.0)

A YAML blueprint builds the same kind of context: `SimulationContext.from_yaml(path)`,
or `desflow run <file>.yaml` from a shell.
"""

import contextlib
import logging
from importlib.metadata import PackageNotFoundError, version
from typing import Iterator

# ---------------------------------------------------------
# Core & Local Components (Always Available)
# ---------------------------------------------------------
from desflow.connectors.decisions.base import BaseDecisions
from desflow.connectors.decisions.python import PythonDecisions
from desflow.connectors.egress.local import ConsoleEgress
from desflow.connectors.ingress.file import FileIngress
from desflow.connectors.ingress.local import LocalIngress
from desflow.builder.context import SimulationContext
from desflow.core.environment import DynamicRealtimeEnvironment
from desflow.core.expressions import Expression, Scope
from desflow.core.faults import SinkFaults
from desflow.builder.flow import Router, Transfer
from desflow.core.registry import (
    DynamicValue,
    ParamChange,
    ParamRejected,
    SimulationRegistry,
)
from desflow.core.sampler import Sampler
from desflow.builder.signals import Signal, SignalFailed
from desflow.builder.task import NO_RECORD, TaskFailed
from desflow.models.faults import (
    ChangeValue,
    Delay,
    Drop,
    Faults,
    NullField,
    Repeat,
    ShiftTime,
)
from desflow.models.flow import Entity, Upstream
from desflow.builder.breakdowns import run_breakdowns
from desflow.core.decisions import DecisionLog
from desflow.core.replay import Row, read_trace, replay_rows
from desflow.builder.incidents import run_incident
from desflow.builder.scenario import run_scenario
from desflow.models.params import (
    BreakdownConfig,
    CapacityConfig,
    ContainerConfig,
    DistributionConfig,
    IncidentConfig,
    SimParameter,
    Unit,
)
from desflow.models.scenario import Step
from desflow.models.split import Split, part
from desflow.models.settings import (
    After,
    Batch,
    Cancel,
    Decide,
    Drain,
    Fire,
    Group,
    Interrupt,
    Listen,
    Member,
    Next,
    On,
    PreemptRule,
    QueueOrder,
    Release,
    Request,
    Resume,
    Rule,
    Running,
    Segment,
    Spawn,
    StartEntity,
    StartPlace,
    Stop,
    Wait,
)
from desflow.models.schemas import EventPayload, LabelPayload, TelemetryPayload
from desflow.resources.container import ContainerBase, DynamicContainer
from desflow.resources.resource import DynamicResource, ResourceBase
from desflow.resources.store import DynamicStore, StoreBase
from desflow.resources.units import UnitResource
from desflow.analysis.fit import FitResult, fit_column
from desflow.analysis.models import LowLevelModel
from desflow.analysis.results import CheckFailed, ExperimentResult
from desflow.analysis.runner import Replications, replicate, run_experiment
from desflow.analysis.spec import (
    Check,
    Compare,
    Control,
    ExperimentSpec,
    Observed,
    Precision,
    Range,
    Search,
)
from desflow.loading import load_context
from desflow.utils import time_to_seconds

try:
    __version__ = version("desflow")
except PackageNotFoundError:
    __version__ = "0.0.0-dev"

logging.getLogger(__name__).addHandler(logging.NullHandler())

# Base exports that require no extra dependencies
__all__ = [
    "DynamicRealtimeEnvironment",
    "Sampler",
    "Signal",
    "SignalFailed",
    "TaskFailed",
    "NO_RECORD",
    "SimulationContext",
    "Expression",
    "Scope",
    "DynamicValue",
    "Row",
    "load_context",
    "ParamChange",
    "ParamRejected",
    "SimulationRegistry",
    "DynamicResource",
    "ResourceBase",
    "UnitResource",
    "DynamicContainer",
    "ContainerBase",
    "DynamicStore",
    "StoreBase",
    "SimParameter",
    "DistributionConfig",
    "CapacityConfig",
    "Unit",
    "BreakdownConfig",
    "run_breakdowns",
    "IncidentConfig",
    "run_incident",
    "run_scenario",
    "Step",
    "After",
    "Batch",
    "Cancel",
    "Decide",
    "Drain",
    "Fire",
    "Group",
    "Interrupt",
    "Listen",
    "Member",
    "Next",
    "On",
    "PreemptRule",
    "QueueOrder",
    "Release",
    "Request",
    "Resume",
    "Rule",
    "Running",
    "Segment",
    "Spawn",
    "StartEntity",
    "StartPlace",
    "Split",
    "part",
    "Stop",
    "Wait",
    "read_trace",
    "replay_rows",
    "ContainerConfig",
    "Entity",
    "Upstream",
    "Router",
    "Transfer",
    "LocalIngress",
    "FileIngress",
    "ConsoleEgress",
    "SinkFaults",
    "Faults",
    "Drop",
    "Repeat",
    "Delay",
    "NullField",
    "ShiftTime",
    "ChangeValue",
    "BaseDecisions",
    "PythonDecisions",
    "DecisionLog",
    "EventPayload",
    "TelemetryPayload",
    "LabelPayload",
    "time_to_seconds",
    "replicate",
    "Replications",
    "LowLevelModel",
    "run_experiment",
    "ExperimentSpec",
    "Check",
    "Compare",
    "Control",
    "Observed",
    "Precision",
    "Range",
    "Search",
    "ExperimentResult",
    "CheckFailed",
    "fit_column",
    "FitResult",
]


# ---------------------------------------------------------
# Optional connectors, each in its own extra. A connector is left out only when a
# package of its extra is missing; any other failure to import it is raised, so a
# fault in a connector module does not look like a missing extra.
# ---------------------------------------------------------
@contextlib.contextmanager
def _without_extra() -> Iterator[None]:
    """Skips the imports in the block when a package outside desflow is missing."""
    try:
        yield
    except ModuleNotFoundError as exc:
        if exc.name is None or exc.name.split(".")[0] == "desflow":
            raise


# Requires `pip install desflow[kafka]`
with _without_extra():
    from desflow.connectors.admin.kafka import KafkaAdminConnector  # noqa: F401

    __all__.append("KafkaAdminConnector")
with _without_extra():
    from desflow.connectors.egress.kafka import KafkaEgress  # noqa: F401

    __all__.append("KafkaEgress")
with _without_extra():
    from desflow.connectors.ingress.kafka import KafkaIngress  # noqa: F401

    __all__.append("KafkaIngress")
with _without_extra():
    from desflow.connectors.decisions.kafka import KafkaDecisions  # noqa: F401

    __all__.append("KafkaDecisions")

# Requires `pip install desflow[parquet]`
with _without_extra():
    from desflow.connectors.egress.storage import (
        JsonlStorageEgress,  # noqa: F401
        ParquetStorageEgress,  # noqa: F401
    )

    __all__.extend(["JsonlStorageEgress", "ParquetStorageEgress"])
with _without_extra():
    from desflow.connectors.egress.memory import InMemoryEgress  # noqa: F401

    __all__.append("InMemoryEgress")

# Requires `pip install desflow[iceberg]`
with _without_extra():
    from desflow.connectors.egress.iceberg import IcebergStorageEgress  # noqa: F401

    __all__.append("IcebergStorageEgress")

# Requires `pip install desflow[postgres]`
with _without_extra():
    from desflow.connectors.egress.postgres import PostgresEgress  # noqa: F401

    __all__.append("PostgresEgress")
with _without_extra():
    from desflow.connectors.ingress.postgres import PostgresIngress  # noqa: F401

    __all__.append("PostgresIngress")

# Requires `pip install desflow[http]`
with _without_extra():
    from desflow.connectors.egress.http import HttpEgress  # noqa: F401

    __all__.append("HttpEgress")

# Requires `pip install desflow[otel]`
with _without_extra():
    from desflow.connectors.egress.otlp import OtlpEgress  # noqa: F401

    __all__.append("OtlpEgress")

# Requires `pip install desflow[redis]`
with _without_extra():
    from desflow.connectors.egress.redis import RedisEgress  # noqa: F401

    __all__.append("RedisEgress")
with _without_extra():
    from desflow.connectors.ingress.redis import RedisIngress  # noqa: F401

    __all__.append("RedisIngress")
