"""PostgreSQL names and the schema set-up that the PostgreSQL ingress and egress share,
and the read of a replay's query."""

import json
from decimal import Decimal
from typing import Any, Dict, List, Optional
from uuid import UUID

import asyncpg

from desflow.connectors._checks import plain_number

_ASCII_LOWER = {
    ord(letter): ord(letter.lower()) for letter in "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
}


def fold(name: str) -> str:
    """
    Returns an unquoted name as PostgreSQL reads it: `A` to `Z` in lower case.

    In a multi-byte encoding such as UTF8, PostgreSQL's `downcase_identifier`
    (`src/backend/parser/scansup.c`) folds only these letters, so `Ärger` stays
    `Ärger`, where `str.lower()` gives `ärger`.

    Args:
        name: A table or column name, without quotes.

    Returns:
        str: The name with `A` to `Z` changed to `a` to `z`.
    """
    return name.translate(_ASCII_LOWER)


def create_schema_sql(name: str) -> Optional[str]:
    """
    Builds the `CREATE SCHEMA IF NOT EXISTS` statement for a qualified table name.

    Args:
        name (str): The table name, such as `dashboard.orders`.

    Returns:
        Optional[str]: The statement, or None when the name has no schema.
    """
    schema, dot, _ = name.rpartition(".")
    return f"CREATE SCHEMA IF NOT EXISTS {schema}" if dot else None


def pool_sizes(given: Dict[str, Any]) -> Dict[str, Any]:
    """The settings of a connector's pool: one connection, unless the user asks for more.

    A connector uses one connection at a time, and asyncpg opens ten by default, so a
    model with ten connectors would take all that a PostgreSQL server allows.

    Args:
        given: The user's arguments for `asyncpg.create_pool`.

    Returns:
        Dict[str, Any]: The arguments with a `min_size` and a `max_size`.
    """
    largest = given.get("max_size", max(1, given.get("min_size", 1)))
    return {"min_size": min(1, largest), "max_size": largest, **given}


async def ensure_schema(conn: Any, name: str) -> None:
    """
    Creates the schema of a qualified table name when the database does not have it.

    `CREATE SCHEMA IF NOT EXISTS` checks the database privilege first, so the schema
    is looked up before it is created: a role that may only use an existing schema is
    not asked to create it. A name with no schema needs nothing. When another
    writer creates the schema between the lookup and the create, the create's error is
    ignored, because the schema then exists.

    Args:
        conn: An asyncpg connection.
        name: The table name, such as `dashboard.params`.
    """
    schema_sql = create_schema_sql(name)
    if schema_sql is None:
        return
    schema = fold(name.rpartition(".")[0])
    known = await conn.fetchval("SELECT 1 FROM pg_namespace WHERE nspname = $1", schema)
    if not known:
        try:
            await conn.execute(schema_sql)
        except (
            asyncpg.exceptions.DuplicateSchemaError,
            asyncpg.exceptions.UniqueViolationError,
        ):
            pass


async def read_query(
    dsn: str, query: str, parse_json: bool = False
) -> List[Dict[str, Any]]:
    """
    Reads every row of a query, in a transaction that can change nothing.

    Args:
        dsn: PostgreSQL connection string (DSN).
        query: The query, one statement.
        parse_json: Whether a `json` or `jsonb` value is parsed and a whole `numeric`
            is an int. They are a text and a float when not.

    Returns:
        List[Dict[str, Any]]: The rows, with a `numeric` as a number and a `uuid` as
            text.

    Raises:
        ValueError: If the query gives two columns one name.
    """
    connection = await asyncpg.connect(dsn)
    try:
        async with connection.transaction(readonly=True):
            statement = await connection.prepare(query)
            columns = statement.get_attributes()
            names = [column.name for column in columns]
            parsed = {
                column.name
                for column in columns
                if parse_json and column.type.name in ("json", "jsonb")
            }
            repeated = sorted({name for name in names if names.count(name) > 1})
            if repeated:
                raise ValueError(
                    f"the query names column {', '.join(repeated)} more than once; "
                    f"rename one of them with AS"
                )
            rows = await statement.fetch()
    finally:
        await connection.close()
    return [
        {
            name: json.loads(row[name])
            if name in parsed and row[name] is not None
            else plain_number(row[name])
            if parse_json and isinstance(row[name], Decimal)
            else _plain(row[name])
            for name in names
        }
        for row in rows
    ]


def _plain(value: Any) -> Any:
    """A value of a row as a record can carry it."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, UUID):
        return str(value)
    return value
