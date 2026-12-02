"""Imports and constructs what the `parquet` extra exists to enable, installed alone."""

from desflow import InMemoryEgress, JsonlStorageEgress, ParquetStorageEgress

JsonlStorageEgress(default_path="data/events.jsonl")
ParquetStorageEgress(default_path="data/events.parquet")
# The in-memory sink builds its tables with pyarrow, from the same extra
InMemoryEgress().table("events")

# The two writers import pyarrow lazily inside their run loops, so
# constructing them does not prove pyarrow is installed.
import pyarrow.parquet
from pyarrow import fs
