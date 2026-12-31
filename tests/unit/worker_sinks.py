"""Sinks that `test_egress_worker.py` runs in a process of their own, which imports them."""

import asyncio
import gc
import logging
import os
import queue

import orjson

from desflow.connectors._schema_registry.errors import SchemaRegistryError
from desflow.connectors.egress.base import BaseEgress


class Keep(BaseEgress):
    """Adds each record to a file, as a line of JSON. A record whose value holds `end`
    raises, `die` ends the process, `log` logs a line, `lose` is counted as lost,
    `hang` never ends and `collector` logs the settings of Python's garbage collector."""

    def __init__(self, path, fail=None):
        if fail:
            raise ValueError(fail)
        self.path = path
        self.held_records = 0

    async def run(self, egress_queue):
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.001)
                continue
            self.held_records = len(batch)
            with self._writing():
                for record in batch:
                    await self._write(record)
                    self.held_records -= 1

    async def _write(self, record):
        value = record["value"]
        if "end" in value:
            raise SchemaRegistryError(403, 40301, value["end"])
        if "die" in value:
            os._exit(3)
        if "log" in value:
            logging.getLogger("desflow.worker_sinks").warning(value["log"])
        if "collector" in value:
            logging.getLogger("desflow.worker_sinks").warning(
                "%s %s", gc.get_threshold()[0], gc.get_freeze_count() > 1000
            )
        if "lose" in value:
            self.lost_records += 1
            return
        if "hang" in value:
            await asyncio.sleep(3600)
        with open(self.path, "ab") as file:
            file.write(orjson.dumps(record["key"]) + b"\n")
