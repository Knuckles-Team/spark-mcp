# CONN-SPARK-MCP-CONNECTOR-CONTENT — The connector serves its packaged content

Owner: spark-mcp. Cross-repo IDs: `SCION-CONNECTOR-CONTROL-R071`, `SCION-CONNECTOR-CONTROL-R073`.

## Purpose and user stories

The `spark-mcp` server serves its packaged skills, prompts and ontology to any client, with no wiring of its own.

## Delivery mapping

Component: spark-mcp connector
Part: conn.data.spark-mcp — spark-mcp

Code: ../../spark_mcp/__init__.py

## Why a new spec

Searched `specs/` of `spark-mcp` with `git grep` for the terms of this spec. No other spec of this repository owns the capability, so this spec owns it.

## User Scenarios & Testing

### User Story 1 - Default content (Priority: P1)

The fleet operator and the engine rely on this behaviour of `spark-mcp`: `pyproject.toml` declares `spark-mcp` as the single `scion_sdk.connector` entry point. It is proven independently of the other stories.

**Acceptance Scenarios**:

1. **Given** the `spark-mcp` connector built from the default branch, **When** `tests/test_default_content_surfaces.py::test_default_content_surfaces` runs, **Then** `resources/list` includes `skill://` and `ontology://`; `prompts/list` includes each packaged prompt.

### Edge Cases

- The vendor service is unreachable or rejects the credential: the connector returns the SDK typed error and never a partial result.
- An argument outside the documented inputs is refused with the SDK typed refusal and causes no effect on the vendor service.

## Requirements

- **FR-001**: Default content. Rows: `CONN-SPARK-MCP-CONNECTOR-CONTENT-R001`.
- **FR-002**: The packaged ontology extends only the core ontology and redeclares no core term (`CONN-SPARK-MCP-CONNECTOR-CONTENT-R002`).

## Success Criteria

- **SC-001**: `resources/list` includes `skill://` and `ontology://`; `prompts/list` includes each packaged prompt. Rows: `CONN-SPARK-MCP-CONNECTOR-CONTENT-R001`.

## Assumptions

- The `spark-mcp` package keeps the entry point and module layout named in the rows.
- The shared SDK supplies the transport, authentication, retry and certification helpers the rows reuse.

## Traceability

| Label | Rows | Design section | Test ID | Evidence |
|---|---|---|---|---|
| FR-001 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R001` | plan.md Production caller chain | T-001 | tests/test_default_content_surfaces.py::test_default_content_surfaces |
| FR-002 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R002` | plan.md Production caller chain | T-002 | tests/test_ontology_extends_core.py::test_pack_declares_no_core_term |

## Cross-connector use cases

The `SparkApplication` records of this connector join the fleet through the shared host key of the `workload-inventory-link` contract: the driver host name of every application (lower-case, port and trailing dot removed) keys the same node that the other inventory emitters mint from the host names they report. Each competency question joins the classes of this connector with the classes of at least two other fleet connectors.

### CQ-1 Which Spark applications ran on the same hosts as the fleet's inventory hosts and containers?

- Join keys: host:{fqdn} from the driver host name (contract `workload-inventory-link`); the `Host` records of `ansible-tower-mcp` and the `Container` records of `container-manager-mcp` carry the same key from the host names they report
- OWL: `SparkApplication` hasLinkKey LinkKey; `Host` hasLinkKey LinkKey; `Container` hasLinkKey LinkKey; the derived property core:sameHost is entailed over the shared key node
- SHACL: every `SparkApplication` record carries at most one hasLinkKey whose key starts with host: and is lower-case, with the port and trailing dot removed
- UQL: SELECT ?a ?h WHERE { ?a a :SparkApplication ; core:sameHost ?h . ?h a :Host }

### CQ-2 Which Spark applications ran on the same hosts as the fleet's deployment stacks and object stores?

- Join keys: host:{fqdn} — the `Stack` and `EndpointGroup` records of `portainer-agent` read the endpoint host name and the `ObjectStore` and `Bucket` records of `objectstore-mcp` read the endpoint host name, all under the contract `workload-inventory-link`; this connector reads the driver host name
- OWL: `Stack` hasLinkKey LinkKey; `ObjectStore` hasLinkKey LinkKey; `SparkApplication` hasLinkKey LinkKey; core:sameHost is derived over the shared key node
- SHACL: a stack or object store whose endpoint has no network host (a unix socket, a file, a loopback) carries no host key, and no key holds the endpoint URL itself
- UQL: SELECT ?s ?o ?a WHERE { ?s a :Stack ; core:sameHost ?h . ?o a :ObjectStore ; core:sameHost ?h . ?a a :SparkApplication ; core:sameHost ?h }

### CQ-3 Which Spark applications share a host with the fleet's managed hosts and hardware nodes?

- Join keys: host:{fqdn} from the `ManagedHost` records of `fan-manager` (the managed host name) and the `HardwareNode` records of `systems-manager` (the node host name), and the driver host name of this connector, all under the contract `workload-inventory-link`
- OWL: `ManagedHost` hasLinkKey LinkKey; `HardwareNode` hasLinkKey LinkKey; `SparkApplication` hasLinkKey LinkKey; core:sameHost is derived over the shared key node
- SHACL: a managed host or hardware node whose name is a loopback carries no host key; two records that share a key node name the same lower-case host
- UQL: SELECT ?a ?m WHERE { ?a a :SparkApplication ; core:sameHost ?h . ?m a :ManagedHost ; core:sameHost ?h }

Cross-repo ID: PIPE-PAGES-R071 (pipelines' video hosting rule — the release-asset publication of CONN-SPARK-MCP-CONNECTOR-CONTENT-R007; it resolves against pipelines' main when its hosting PR merges).
