"""Writes three recorded orders to a Parquet file on S3-compatible storage, which
stored_orders replays.

Needs the parquet extra, SeaweedFS (odctl up seaweedfs) and a bucket called warehouse.
Run it with: python orders_to_storage.py
"""

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow.fs import S3FileSystem

ORDERS = [
    {"time": 5.0, "order_id": "A1001", "size": "medium"},
    {"time": 6.5, "order_id": "A1002", "size": "small"},
    {"time": 30.0, "order_id": "A1003", "size": "large"},
]
storage = S3FileSystem(
    access_key="user",
    secret_key="password",
    endpoint_override="127.0.0.1:8333",
    scheme="http",
)

if __name__ == "__main__":
    table = pa.Table.from_pylist(ORDERS)
    pq.write_table(table, "warehouse/orders.parquet", filesystem=storage)
