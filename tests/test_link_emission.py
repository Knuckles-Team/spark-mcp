"""Executor records join the workload-inventory link by host (CONN-SPARK-MCP-CONNECTOR-CONTENT-R005)."""

from __future__ import annotations

import asyncio
import json

import pytest
from fastmcp import Client
from link_support import sync_source
from scion_sdk.connector import build_server
from scion_sdk.ingest import load_declaration
from scion_sdk.links import get_contract, normalize_key
from scion_sdk.manifest.sources import IngestSourceDeclaration

PACKAGE = "spark_mcp"
SOURCE = "spark-executor-hosts"
PARENT = "spark-applications"
CONTRACT = "workload-inventory-link"

pytestmark = pytest.mark.spec("CONN-SPARK-MCP-CONNECTOR-CONTENT-R005")

# Recorded real shape: the served tool wraps the bare upstream array of
# ExecutorSummary entries the executors operation returns (driver entry id
# "driver", worker entries with integer ids, each carrying hostPort).
APPLICATION = {"id": "app-123", "name": "demo"}
EXECUTORS = [
    {
        "id": "driver",
        "hostPort": "Spark-Runner-0.Example.Test.:41234",
        "rpcPort": 0,
        "isActive": True,
    },
    {
        "id": 1,
        "hostPort": "worker-1.example.test:34567",
        "rpcPort": 34567,
        "isActive": True,
    },
]


def _sync(records: list[dict], parents: dict | None = None):
    return asyncio.run(
        sync_source(
            PACKAGE, SOURCE, records, parents=parents or {PARENT: [APPLICATION]}
        )
    )


def test_the_executor_source_declares_a_peer_edge_of_the_contract() -> None:
    spec = load_declaration(PACKAGE).source(SOURCE)
    assert spec is not None and spec.record_type == "SparkApplication"
    (edge,) = spec.edges
    assert (edge.contract, edge.role) == (CONTRACT, "peer")
    assert (edge.relationship, edge.target_field) == ("hasLinkKey", "hostPort")
    assert spec.for_each is not None
    assert (spec.for_each.source, spec.for_each.argument, spec.for_each.field) == (
        PARENT,
        "app_id",
        "id",
    )


def test_the_driver_record_mints_the_shared_host_key_through_the_contract() -> None:
    contract = get_contract(CONTRACT)
    report, batches = _sync(EXECUTORS)
    assert report.state == "completed" and report.link_refusals == 0
    assert report.submitted == 2
    (changes,) = batches
    expected = {
        str(record["id"]): normalize_key(contract, record["hostPort"])
        for record in EXECUTORS
    }
    assert expected == {
        "driver": "host:spark-runner-0.example.test",
        "1": "host:worker-1.example.test",
    }
    assert {
        e.id: e.properties for e in changes.entities if e.node_type == "LinkKey"
    } == {
        f"linkkey:{CONTRACT}:{key}": {"contract": CONTRACT, "key": key}
        for key in expected.values()
    }
    joined = {
        (r.source.id, r.target)
        for r in changes.relationships
        if r.relationship == "hasLinkKey"
    }
    assert joined == {
        (record_id, f"linkkey:{CONTRACT}:{key}") for record_id, key in expected.items()
    }
    # The driver entry carries the driver host: the application-to-host join.
    assert (
        "driver",
        f"linkkey:{CONTRACT}:host:spark-runner-0.example.test",
    ) in joined


def test_an_unusable_host_refuses_that_edge_only() -> None:
    records = [
        {"id": "driver", "hostPort": "localhost:4040", "isActive": True},
        {"id": 1, "hostPort": "worker-1.example.test:34567", "isActive": True},
    ]
    report, batches = _sync(records)
    assert report.state == "completed" and report.submitted == 2
    assert report.link_refusals == 1
    (sample,) = report.link_refusal_samples
    assert (sample.record_id, sample.code, sample.contract) == (
        "driver",
        "LINK_KEY_INVALID",
        CONTRACT,
    )
    (changes,) = batches
    assert {e.id for e in changes.entities if e.node_type == "LinkKey"} == {
        f"linkkey:{CONTRACT}:host:worker-1.example.test"
    }


def test_the_served_declaration_reads_back_with_its_edge() -> None:
    """``connector://resources`` serves the declaration, edge included, and it parses again."""

    async def read() -> str:
        server = build_server(PACKAGE, command_args=[])[1]
        async with Client(server) as client:
            return (await client.read_resource("connector://resources"))[0].text

    declaration = IngestSourceDeclaration.model_validate(
        json.loads(asyncio.run(read()))
    )
    served = declaration.source(SOURCE)
    assert served is not None
    assert [(e.contract, e.role, e.relationship) for e in served.edges] == [
        (CONTRACT, "peer", "hasLinkKey")
    ]
