# CONN-SPARK-MCP-CONNECTOR-CONTENT — Quickstart

Governing spec: [spec.md](spec.md).

## Scenario: the served surface reads through the package aggregator

Rows: `CONN-SPARK-MCP-CONNECTOR-CONTENT-R004`.

```bash
uv run --frozen --no-sync pytest tests/test_surface_aggregator.py
```

Expected: the served surface reads byte-identical through the
declaration module alone and through the aggregator's reachable
modules (planned: the owning change adds the test).

## Scenario: the driver host emits its peer key edge

Rows: `CONN-SPARK-MCP-CONNECTOR-CONTENT-R005`.

```bash
uv run --frozen --no-sync pytest tests/test_link_emission.py
```

Expected: the driver record mints the shared host key through the
contract normalizer, a `hostPort` with no usable host refuses that
edge only while the run completes, and the served
`connector://resources` declaration reads back with its edge.
