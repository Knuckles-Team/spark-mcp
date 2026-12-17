# Spark

[Pages](https://knuckles-team.github.io/spark-mcp/) | [Canopy](https://knuckles-team.github.io/architecture/#repo=spark-mcp) | [Organization](https://knuckles-team.github.io/)

[![PyPI](https://img.shields.io/pypi/v/spark-mcp)](https://pypi.org/project/spark-mcp/) [![License](https://img.shields.io/pypi/l/spark-mcp)](LICENSE) [![CI](https://github.com/Knuckles-Team/spark-mcp/actions/workflows/connector.yml/badge.svg)](https://github.com/Knuckles-Team/spark-mcp/actions/workflows/connector.yml)

Run SQL and read tables on a Spark cluster, watch its applications, jobs and stages, and run recorded data transforms.

## What you can ask

- Run SELECT region, count(*) FROM sales.orders GROUP BY region and show me the rows.
- What columns does the sales.orders table have, and how many rows does it hold?
- Which Spark applications ran today, and which stages of the slowest one took the longest?

## Use it through Arbora

```bash
arbora plugin install --harness <harness>
```

`<harness>` is one of `claude-code`, `opencode`, `codex`, `grok`. Then ask your harness to find the tools: `find(intent="Spark tools")`. Arbora serves this connector as the fleet server `spark-mcp`.

If `find` does not list the tools, the connector is not enabled in your Arbora yet. Ask the operator of your Arbora to enable `spark-mcp`, or start it yourself as below.

Without Arbora, install the package and start the server yourself:

```bash
pip install spark-mcp
SPARK_CONNECT_URL=sc://example.com:15002 spark-mcp --transport stdio
```

## Example

Lists the databases of the current Spark catalog; nothing is changed.

```python
act(
    op="fleet.call",
    params={
        "server": "spark-mcp",
        "tool": "spark_list_databases",
        "arguments": {},
    },
)
```

## Tools by purpose

41 tools; 34 only read and change nothing. The last column names every tool that changes or removes data.

| Purpose | What you can do | Tools that change or remove data |
|---|---|---|
| SQL and table reads | Run a SQL statement, read rows from a table, count and summarise them, and show the query plan. | `spark_sql` |
| Catalog | List catalogs, databases, tables, columns and functions, and show the current catalog. | none |
| Session | Check the Spark session and version, and interrupt the operations running on it. | `spark_cancel` |
| Applications | List applications, and read an application's environment, executors and background processes. | none |
| Jobs, stages and tasks | Inspect jobs, stages and tasks of an application, and kill a running job or stage. | `spark_kill_job`, `spark_kill_stage` |
| SQL executions and storage | Read the SQL executions of an application with their plans and metrics, and its persisted RDDs. | none |
| Transforms | Run a transform manifest, re-run an earlier run and list the recorded runs. | `spark_rerun_transform`, `spark_submit_transform` |
| Lineage | Show the lineage listener configuration and its events. | none |
| Knowledge graph | Load one transform run, with its application and job, into the knowledge graph. | `spark_ingest_run` |

## Settings

| Setting | Required | What it does |
|---|---|---|
| `SPARK_CONNECT_URL` | yes | Address of the Spark Connect server. |
| `SPARK_CONNECT_USE_SSL` | no | Use TLS to reach Spark Connect; on by default, set to false only for a plain-text server. |
| `SPARK_UI_URL` | no | Address of the live Spark UI, used to monitor running applications. |
| `SPARK_HISTORY_URL` | no | Address of the Spark History Server, used to read finished applications. |
| `SPARK_ENABLE_TRANSFORMS` | no | Set to true to allow running transform manifests; they are refused otherwise. |

Transport, port, TLS profile and telemetry settings that every connector shares come from the SDK (`SCION_*` and `MCP_*`; see the scion-sdk documentation). Secrets are never written to logs.

## Development

```bash
scripts/bootstrap.sh
uv run pytest
```

Architecture and the full environment-variable reference are in [`docs/`](docs/).

## License

MIT. See [LICENSE](LICENSE).
