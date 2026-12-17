# Configuration

| Variable | Default | Notes |
|----------|---------|-------|
| `SPARK_CONNECT_URL` | `sc://spark-connect.apps.svc:15002` | Spark Connect gRPC endpoint |
| `SPARK_SUBMIT_TIMEOUT_S` | `300` | Submission timeout budget (no measured baseline for typical job duration yet) |
| `SPARK_LAKEHOUSE_CATALOG` | `lakehouse` | Iceberg catalog name (already registered server-side) |
| `SPARK_LAKEHOUSE_SCOPE` | `lakekeeper` | Must stay explicit — never the shared-client default `catalog` |
| `SPARK_UI_URL` | built-in in-cluster address | Spark monitoring REST endpoint of the live driver UI (`/api/v1`): applications, jobs, stages, executors, storage, environment, SQL executions |
| `SPARK_HISTORY_URL` | built-in in-cluster address | Spark History Server REST endpoint, used to read finished applications |
| `SPARK_REST_TIMEOUT_S` | `30` | Timeout in seconds for the monitoring REST calls |
| `SPARK_ENABLE_TRANSFORMS` | `False` | Write gate for `spark_submit_transform`/`spark_rerun_transform` |
| `SPARK_CONNECT_ATTACH_IDENTITY_TOKEN` | `False` | Requires `SPARK_CONNECT_USE_SSL=True` too — see architecture.md |
| `SPARK_CONNECT_USE_SSL` | `True` | TLS is the default for new deployments; set `False` only as a transitional plaintext opt-out |
| `SPARK_SERVICE_CLIENT_ID` / `SPARK_SERVICE_CLIENT_SECRET` | — | Keycloak client-credentials, minted even when attach is disabled |
| `SPARK_OAUTH_SCOPE` | `lakekeeper` | OAuth2 scope for the identity token mint |
| `SPARK_OAUTH_TOKEN_URL` | derived from `SPARK_KEYCLOAK_URL`/`SPARK_KEYCLOAK_REALM` | Full override |
| `SPARK_KEYCLOAK_URL` | `http://localhost:8080` | |
| `SPARK_KEYCLOAK_REALM` | `homelab` | |
| `SPARKTOOL` | `True` | Tool-surface toggle |
| `INGESTTOOL` | `True` | Tool-surface toggle |
| `MCP_TOOL_MODE` | `intent` | Standard fleet MCP tool-exposure mode |

See `.env.example` for the full template.

## Runtime notes

SQL, DataFrame and catalog operations use `pyspark-client` (the thin Spark Connect client); monitoring uses the REST endpoints above. The package supports Python 3.12 to 3.14 against a Spark 4.1 server. `pyspark-client` ships only a pure-Python sdist, so it is the one dependency built from source (`allow-source-build` in `pyproject.toml`). The `pyspark[connect]` gRPC client has a JVM-side dependency, so images that run it need a headless JRE.

## TLS default and rollout

`SPARK_CONNECT_USE_SSL` defaults to `True`: new Spark Connect deployments run over
TLS by default, and no identity credential crosses a plaintext session. Attaching
an identity token (`SPARK_CONNECT_ATTACH_IDENTITY_TOKEN=True`) over a non-TLS
channel refuses with `PLAINTEXT_IDENTITY_REFUSED`.

A live plaintext deployment keeps serving by setting `SPARK_CONNECT_USE_SSL=false`
explicitly, which logs a one-time deprecation warning. Treat that opt-out as
transitional: front the Connect endpoint with TLS and remove the override so the
session runs over the TLS default.
