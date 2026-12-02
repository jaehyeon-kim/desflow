import asyncio
import logging
import queue
from collections import Counter
from typing import Any, Dict, List

from desflow.connectors.egress.base import (
    READING_PATHS,
    BaseEgress,
    drop_reserved_keys,
    extract_dict,
    flatten_record,
    load_arrow,
    require_packages,
    rows_table,
    warn_skipped,
)

logger = logging.getLogger(__name__)

# The destination of each stream type: a labels sink receives only labels, and a
# trace sink only the trace
_DESTINATIONS = {
    "event": "events",
    "telemetry": "telemetry",
    "label": "labels",
    "trace": "trace",
}
# The step and segment readings have a mapping as their value, and a statistic a
# number, so the readings are kept apart and each table has one type of value
_STEPS = "steps"
_NAMES = ("events", "telemetry", _STEPS, "labels", "trace")


class InMemoryEgress(BaseEgress):
    """
    Keeps a run's records in memory and returns them as `pyarrow` tables.

    It suits a Python program that uses the records in the same process, for
    example to train or test a model, with no file or service. Each record is kept
    in one destination, named by its stream type: `events`, `telemetry`, and
    `labels` or `trace` on a sink added with `when="labels"` or `when="trace"`. The
    readings of `run.steps` and `run.segments` (`system.simulation.step` and
    `system.simulation.segment`) are telemetry with a mapping as their `value`, so
    they are kept apart, in `steps`, and the `telemetry` table holds every other
    telemetry record. A number in its `value` is a double, as a statistic's is; a
    value the model publishes itself keeps its own type, and a destination whose
    values cannot share one column raises `ValueError` when its table is built. An
    event, a label and a trace record become flat rows, with the `value` mapping
    unpacked into columns, as the Parquet sink writes them; a telemetry record keeps
    its `value`. With `envelope=False` on the entry, an event's row is its `value`
    alone.

    The records are emptied when a run starts, so a context run twice holds only
    the second run. A YAML blueprint cannot name this sink, because `desflow run`
    has no program to hand the tables to: build the context with
    `SimulationContext.from_yaml()`, then attach it with `add_egress()`.

    Examples:
        ```python
        from desflow import InMemoryEgress, SimulationContext

        sink = InMemoryEgress()
        app = SimulationContext.from_yaml("shop.yaml").add_egress(sink)

        if __name__ == "__main__":
            app.run(until=60)
            events = sink.table("events")
        ```
    """

    def __init__(self) -> None:
        """
        Creates an empty sink.

        Raises:
            ImportError: If pyarrow is not installed (the `parquet` extra).
        """
        require_packages("InMemoryEgress", "parquet", "pyarrow")
        self._rows: Dict[str, List[dict]] = {}

    def _load_libraries(self) -> None:
        """Imports `pyarrow`, and what it loads on its first table, before the run."""
        load_arrow()

    async def run(self, egress_queue: queue.Queue) -> None:
        """
        Keeps each batch from the queue, by destination, until the run ends.

        The records of the last run are emptied first.

        Args:
            egress_queue: A thread-safe queue of batches from the environment.
        """
        self._rows = {}
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.1)
                continue
            self._keep(batch)

    def _keep(self, batch: list) -> None:
        """Adds the rows of one batch to their destinations."""
        batch = drop_reserved_keys(batch, self)
        skipped: Counter = Counter()
        for data in batch:
            record = extract_dict(data)
            stream_type = str(record.get("stream_type"))
            destination = _DESTINATIONS.get(stream_type, "events")
            if stream_type == "telemetry":
                row = dict(record)
                if record.get("path_id") in READING_PATHS:
                    destination = _STEPS
            elif self.envelope or stream_type == "label":
                row = flatten_record(record)
            elif isinstance(record.get("value"), dict):
                row = dict(record["value"])
            else:
                skipped["not_mapping"] += 1
                continue
            self._rows.setdefault(destination, []).append(row)
        warn_skipped(self, skipped)

    def table(self, name: str = "events") -> Any:
        """
        Returns the records of one destination as a table.

        A key that first appears in a later record still gets its column, which
        holds null in the rows without it. The types are those the Parquet sink
        writes: a statistic's `value` is a double, a step or segment reading's
        `value` a struct, and `timestamp` is the record's ISO text.

        Args:
            name: `events`, `telemetry`, `steps`, `labels` or `trace`.

        Returns:
            pyarrow.Table: One row per record, in the order they were published. A
                destination with no records gives an empty table.

        Raises:
            ValueError: If `name` is not a destination, or the records cannot form
                one table, such as a telemetry value of your own that is a mapping
                beside the statistics, whose `value` is a number.
        """
        if name not in _NAMES:
            raise ValueError(
                f"InMemoryEgress has no destination {name!r}. Use one of "
                f"{', '.join(_NAMES)}"
            )
        import pyarrow as pa

        rows = list(self._rows.get(name, []))
        try:
            return rows_table(rows, pa)
        except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError) as exc:
            raise ValueError(
                f"InMemoryEgress cannot make the {name} table: "
                f"{str(exc).rstrip('.')}. One column cannot hold the values of its "
                f"records, such as a number in one record and a mapping in another"
            ) from None

    def tables(self) -> Dict[str, Any]:
        """
        Returns every destination that holds records, as tables.

        Returns:
            Dict[str, pyarrow.Table]: The table of each destination, by name, as
                `table` makes it.

        Raises:
            ValueError: If the records of a destination cannot form one table.
        """
        return {name: self.table(name) for name in list(self._rows)}
