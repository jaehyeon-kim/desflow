"""The blocks of the Examples pages."""

import json
import re
from pathlib import Path
from typing import Callable, Dict, List

from .capture import event_lines, fields, yaml_records
from .commands import command, sample


def local_records() -> List[str]:
    """Local Simulation: the first capacity reading, the first order, and the change."""
    lines = yaml_records("examples/yaml/local.yaml")
    capacity = [line for line in lines if "packers.capacity'" in line]
    orders = [line for line in event_lines(lines) if fields(line)["key"] == "orders-1"]
    changed = [line for line in capacity if fields(line)["value"] == 3][:1]
    return sorted(
        capacity[:1] + orders + changed, key=lambda line: fields(line)["sim_ts"]
    )


def _example_sample(name: str, events: int) -> Callable[[], List[str]]:
    """An example page: the first records of `desflow run examples/yaml/<name>.yaml
    --sample <events> --stdout`."""

    def block() -> List[str]:
        return sample(f"examples/yaml/{name}.yaml", events, "--stdout")

    return block


def _waiting(record: dict) -> bool:
    """Whether the record says that a task was queued or started."""
    value = record["value"]
    return isinstance(value, dict) and value.get("status") in ("queued", "started")


# What a gallery entry shows: the records of the whole run that make its point.
_GALLERY_RECORDS: Dict[str, Callable[[dict], bool]] = {
    "retail_records_to_three_sinks": lambda r: (
        r["key"] in ("customers-19", "products-3", "orders-1")
    ),
    "film_rental_store": lambda r: (
        r["key"] in ("films-18", "customers-3", "rentals-1") and not _waiting(r)
    ),
    "auction_streams": lambda r: (
        r["key"] in ("people-1", "people-10", "auctions-2", "bids-1")
    ),
    "shoppers_add_items_then_pay_or_abandon": lambda r: (
        r["key"] in ("shoppers-5", "shoppers-8")
    ),
    "visitors_drop_out_at_each_signup_step": lambda r: (
        r["key"] == "visitors-7" and not _waiting(r)
    ),
    "customer_deletes_become_kafka_tombstones": lambda r: (
        r["key"] in ("0", "18") and r["sim_ts"] < 15.5
    ),
    "stolen_card_makes_three_large_payments": lambda r: (
        r["key"] == "card-16" and r["sim_ts"] < 23
    ),
    "bets_are_settled_and_winners_paid": lambda r: (
        r["key"] in ("bets-1", "bets-3") and not _waiting(r)
    ),
    "stock_queries_read_the_latest_level": lambda r: (
        r["value"]["sku"] == "sku-5" and r["sim_ts"] < 10
    ),
    "requests_become_traces_of_nested_spans": lambda r: (
        r["key"] == "requests-1" and not _waiting(r)
    ),
    "point_in_time_training_set": lambda r: (
        r["key"] == "customer-4"
        and not _waiting(r)
        and r["value"]["as_of"] < "2026-01-04"
    ),
    "orders_wait_for_busy_packers": lambda r: (
        r["key"] == "orders-4" or (r["key"] == "orders-1" and not _waiting(r))
    ),
    "machine_slows_as_it_wears": lambda r: (
        r["key"] in ("blanks-1", "blanks-560", "blanks-749")
        and r["value"].get("status") != "queued"
    ),
    "capacity_drops_and_queue_grows": lambda r: (
        r["sim_ts"] in (20, 30, 40, 60)
        and r.get("path_id", "").endswith((".capacity", ".queue_length"))
    ),
    "callers_hang_up_after_waiting_too_long": lambda r: (
        r["key"] in ("calls-3", "calls-4")
    ),
    "urgent_tickets_are_served_first": lambda r: (
        r["key"] in ("tickets-28", "tickets-29")
    ),
    "audits_with_findings_need_a_follow_up": lambda r: r["key"] == "audits_due-4",
}


def _gallery_records(slug: str) -> Callable[[], List[str]]:
    """A gallery page: the records of `desflow run <slug>.yaml --stdout` that make the
    point of the entry, or its first records."""
    path = f"examples/gallery/{slug}.yaml"
    wanted = _GALLERY_RECORDS.get(slug)
    of_events = slug != "capacity_drops_and_queue_grows"

    def block() -> List[str]:
        if wanted is None:
            return sample(path, 3 if slug == "taxi_rides" else 5, "--stdout")
        kept = []
        for line in command("run", path, "--stdout"):
            record = json.loads(line)
            if of_events == (record["stream_type"] == "event") and wanted(record):
                kept.append(re.sub(r'"timestamp":"[^"]*"', '"timestamp":"..."', line))
        return kept

    return block


GALLERY_BLOCKS: Dict[str, Callable[[], List[str]]] = {
    f"gallery-{path.stem}": _gallery_records(path.stem)
    for path in sorted(
        (Path(__file__).resolve().parents[2] / "examples" / "gallery").glob("*.yaml")
    )
}

BLOCKS: Dict[str, Callable[[], List[str]]] = {
    **GALLERY_BLOCKS,
    "kafka-sample": _example_sample("kafka", 5),
    "parquet-sample": _example_sample("parquet", 4),
    "iceberg-sample": _example_sample("iceberg", 4),
    "postgres-sample": _example_sample("postgres", 3),
    "redis-sample": _example_sample("redis", 3),
    "backfill-live-sample": _example_sample("backfill_live", 4),
    "related-records-sample": _example_sample("advanced/postgres_orders", 2),
    "local-records": local_records,
}
