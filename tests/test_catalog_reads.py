"""CONN-SPARK-MCP-SPARK4-R002: each catalog read lists the Spark catalog and is read-only."""

from __future__ import annotations

from collections import namedtuple

import pytest

from spark_mcp.api.api_client_spark import SparkApi

pytestmark = pytest.mark.spec("CONN-SPARK-MCP-SPARK4-R002")

Item = namedtuple("Item", "name")
READS = {
    "list_catalogs": ((), "catalogs", "listCatalogs"),
    "list_databases": ((), "databases", "listDatabases"),
    "list_tables": ((), "tables", "listTables"),
    "list_columns": (("t",), "columns", "listColumns"),
    "list_functions": ((), "functions", "listFunctions"),
}


class _Catalog:
    def __getattr__(self, name):
        return lambda *args: [Item("one"), Item("two")]


class _Session:
    catalog = _Catalog()


def test_each_catalog_read_carries_the_read_only_hint() -> None:
    client = SparkApi(remote_url="sc://spark-connect.example:15002")
    client._session = _Session()
    for method, (args, key, _spark_call) in READS.items():
        assert getattr(SparkApi, method).__http_method__ == "GET"
        result = getattr(client, method)(*args)
        assert result["count"] == 2
        assert result[key] == [{"name": "one"}, {"name": "two"}]
