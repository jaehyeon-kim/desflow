"""Reads the rows of an Iceberg table."""

from decimal import Decimal
from typing import Any, Dict, List, Mapping, Optional
from uuid import UUID

from desflow.connectors.egress.iceberg import _catalog_property


def read_table(
    table: str, catalog: Mapping[str, Any], row_filter: Optional[str] = None
) -> List[Dict[str, Any]]:
    """
    Reads the rows of the table's current snapshot.

    Args:
        table: The table, as `namespace.table`.
        catalog: PyIceberg's catalog properties, as `IcebergStorageEgress` takes them.
        row_filter: Which rows to read, as PyIceberg writes a filter, such as
            `ended >= '2026-10-01'`. None reads all of them.

    Returns:
        List[Dict[str, Any]]: The rows, with a decimal as a float and a UUID as text.

    Raises:
        ValueError: If the catalog or the table cannot be read, or the filter is wrong.
        ImportError: If the package of the catalog's type is not installed.
    """
    from pyiceberg.catalog import load_catalog

    properties = {key: _catalog_property(value) for key, value in catalog.items()}
    name = properties.pop("name", None)
    try:
        found = load_catalog(name, **properties).load_table(table)
        scan = found.scan(row_filter=row_filter) if row_filter else found.scan()
        rows = scan.to_arrow().to_pylist()
    except ImportError:
        raise
    except Exception as error:
        # PyIceberg, PyArrow and the client of a catalog each have errors of their own
        raise ValueError(
            f"table {table} could not be read: {type(error).__name__}: {error}"
        ) from None
    return [{key: _plain(value) for key, value in row.items()} for row in rows]


def _plain(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    return str(value) if isinstance(value, UUID) else value
