"""The values of one run of a split: numbers that no other run gives, and shared rows
that all runs hold in the same order.

`SplitValues` takes the place of `ValueRuntime` in such a run. An ordinary run uses none
of this.
"""

from typing import Any, Callable, Dict, FrozenSet, Iterable, List, Mapping, Tuple

import numpy as np

from desflow.core.sampler import stream_key
from desflow.values.models import Gen, Row
from desflow.values.runtime import ValueRuntime, _RowCursor, _Rows

# A row that a run added in the window: its time, its task and the payload
NewRow = Tuple[float, str, Mapping[str, Any]]


class SplitValues(ValueRuntime):
    """The state the generators of one run of a split share.

    Attributes:
        index: The number of the run, from 0.
        runs: The number of runs.
        job_seed: The seed of the whole job, for what is the same in each run.
        shared: The tasks whose rows every run sees.
        new_rows: The rows of the shared tasks that this run added since the last call of
            `take_rows`, in order.
    """

    def __init__(
        self,
        *args: Any,
        index: int,
        runs: int,
        job_seed: int,
        shared: FrozenSet[str],
        **kwargs: Any,
    ):
        """
        Args:
            *args: As for `ValueRuntime`.
            index: The number of the run, from 0.
            runs: The number of runs.
            job_seed: The seed of the whole job.
            shared: The tasks whose rows every run sees.
            **kwargs: As for `ValueRuntime`.
        """
        super().__init__(*args, **kwargs)
        self.index = index
        self.runs = runs
        self.job_seed = job_seed
        self.shared = shared
        self.new_rows: List[NewRow] = []
        # The next row of the file, over all runs, of each `row` generator
        self._next_row: Dict[str, int] = {}
        self._orders: Dict[str, np.random.Generator] = {}
        # How many orders of the rows each `row` generator with shuffle has drawn
        self._passes: Dict[str, int] = {}

    def counter(self, node: Gen) -> Callable[[], int]:
        """See `ValueRuntime.counter`. The counts of all runs together are those of one
        run, each given once.

        Args:
            node: The generator.
        """
        count, index, runs = super().counter(node), self.index, self.runs
        return lambda: count() * runs + index

    def keep_rows(self, task: str, size: int, fixed: bool = False) -> None:
        """See `ValueRuntime.keep_rows`.

        Args:
            task: The name of the task.
            size: How many rows to keep.
            fixed: Whether nothing can change a payload after it is written.
        """
        if task in self.shared:
            self._kept.setdefault(task, SharedRows(size, fixed))
        else:
            super().keep_rows(task, size, fixed)

    def record(self, task: str, payload: Any, entity: Any) -> None:
        """See `ValueRuntime.record`. A row of a shared task is noted for the others.

        Args:
            task: The name of the task.
            payload: The payload that was published.
            entity: The entity the task ran for.
        """
        super().record(task, payload, entity)
        if task in self.shared and isinstance(payload, Mapping):
            self.new_rows.append((self.env.now, task, payload))

    def take_rows(self) -> List[NewRow]:
        """The rows added since the last call."""
        rows, self.new_rows = self.new_rows, []
        return rows

    def merge_rows(self, rows: Iterable[Tuple[str, Mapping[str, Any]]]) -> None:
        """Puts the rows that all runs added in a window in place of those that this run
        added, so every run holds the same rows in the same order.

        Args:
            rows: The task and the payload of each row, in the one order of the runs.
        """
        for task in self.shared:
            self._shared_rows(task).take_back()
        for task, payload in rows:
            self._shared_rows(task).add(payload)
        for task in self.shared:
            self._shared_rows(task).settle()

    def _shared_rows(self, task: str) -> "SharedRows":
        """The rows of a shared task. Those of a task that no value reads are kept too,
        because a task's function may read them."""
        rows = self._kept.get(task)
        assert isinstance(rows, SharedRows)  # keep_rows made it
        return rows

    def pick_row(self, node: Row, rows: List[Dict[str, Any]]) -> Dict[str, Any]:
        """See `ValueRuntime.pick_row`. Rows taken in an order are divided over the runs.

        Args:
            node: The generator.
            rows: The rows of the file.
        """
        if node.order == "random":
            return super().pick_row(node, rows)
        path = node._path
        cursor = self._rows.get(path)
        if cursor is None:
            cursor = self._rows[path] = _RowCursor(len(rows))
        number = self._next_row.get(path, self.index)
        passed, position = divmod(number, len(rows))
        if passed and node.order != "circular" and node.on_end != "loop":
            cursor.position = len(rows)  # which ends the rows as in one run
            return super().pick_row(node, rows)
        self._next_row[path] = number + self.runs
        if node.order == "shuffle":
            self._shuffle(path, cursor, passed)
        cursor.position = position
        return super().pick_row(node, rows)

    def _shuffle(self, path: str, cursor: _RowCursor, passed: int) -> None:
        """Gives the cursor the order of the rows after `passed` passes, which is the
        same in each run."""
        orders = self._orders.get(path)
        if orders is None:
            name = self._template_numbers.place(path)
            sequence = np.random.SeedSequence(self.job_seed, spawn_key=stream_key(name))
            orders = self._orders[path] = np.random.default_rng(sequence)
        for _ in range(self._passes.get(path, 0), passed + 1):
            cursor.order = [int(i) for i in orders.permutation(cursor.size)]
        self._passes[path] = passed + 1


class SharedRows(_Rows):
    """The rows of a task that all runs of a split share. The oldest rows leave at the
    end of a window only, because a run could not put back a row that left for one of
    its own."""

    def __init__(self, size: int, fixed: bool = False):
        super().__init__(size, fixed)
        # How many of the entries every run holds
        self._settled = 0

    def add(self, row: Mapping[str, Any]) -> None:
        """Adds a row as the newest.

        Args:
            row: The payload.
        """
        entry = (self._written, row)
        self._written += 1
        self.entries.append(entry)
        for index in self._latest.values():
            index.add(entry)
        for field, cells in list(self._columns.items()):
            self._add_cell(field, cells, row)

    def take_back(self) -> None:
        """Takes out the rows added since the last window. The caller adds each of them
        again, so `latest` finds them there."""
        del self.entries[self._settled :]
        for cells in self._columns.values():
            del cells[self._settled :]

    def settle(self) -> None:
        """Drops the oldest rows past `size`, at the end of a window."""
        extra = len(self) - self.size
        if extra > 0:
            for entry in self.entries[:extra]:
                for index in self._latest.values():
                    index.drop(entry)
            del self.entries[:extra]
            for cells in self._columns.values():
                del cells[:extra]
        self._settled = len(self.entries)
