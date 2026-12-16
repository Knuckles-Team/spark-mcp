# CONN-SPARK-MCP-CONNECTOR-CONTENT — Test specification

Governing spec: [spec.md](spec.md).

| Test ID | Requirement | Proving test | Expected observation |
|---|---|---|---|
| T-001 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R001` | `tests/test_default_content_surfaces.py::test_default_content_surfaces` (planned) | `resources/list` includes `skill://` and `ontology://`; `prompts/list` includes each packaged prompt. |
| T-002 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R002` | `tests/test_ontology_extends_core.py::test_pack_declares_no_core_term` | The packaged Turtle redeclares no core class or property. |
| T-003 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R006` | `tests/test_repo_video_source.py::test_the_video_source_shape_is_valid` |
| T-004 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R006` | `tests/test_repo_video_source.py::test_the_video_source_stays_inside_the_sentence_ceiling` |
| T-005 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R006` | `tests/test_repo_video_source.py::test_the_video_source_names_its_grounding` |
| T-006 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R006` | `tests/test_repo_video_source.py::test_the_video_source_holds_no_private_content` |
| T-007 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R007` | `tests/test_repo_video_source.py::test_the_scene_content_digest_matches_the_sources` |
| T-008 | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R007` | `tests/test_repo_video_source.py::test_the_readme_links_the_video_by_release_asset_url` |

## Negative and boundary cases

Each proving test above includes the refusal or error case that its row names. A vendor outage or an unauthorised call must return the SDK typed error.

## Quality and release proof

Run `uv run pytest tests` and `pre-commit run --all-files` from the repository root. A planned test is added by the code change that lands the row.

## Row test entries

- `CONN-SPARK-MCP-CONNECTOR-CONTENT-R006`: `tests/test_repo_video_source.py::test_the_video_source_shape_is_valid` (with the ceiling, grounding and privacy tests beside it): the committed source validates against its shape, stays inside the sentence ceiling, names the document each sentence echoes, and holds no private content.
- `CONN-SPARK-MCP-CONNECTOR-CONTENT-R007`: `tests/test_repo_video_source.py::test_the_scene_content_digest_matches_the_sources` (with the release-asset embed test beside it): the recorded scene content digest matches the committed scene sources, and the README links the video by release asset URL.

- `CONN-SPARK-MCP-CONNECTOR-CONTENT-R003`: `tests/test_scion_0_17.py::test_the_scion_sdk_0_17_line_is_served` — parses pyproject.toml, asserts every scion-sdk requirement holds >=0.17.1,<0.18, reads uv.lock for a resolved 0.17.1 scion-sdk, and imports the SDK RefusalError the served refusals ride on.
- `CONN-SPARK-MCP-CONNECTOR-CONTENT-R004`: `tests/test_surface_aggregator.py::test_the_served_surface_is_byte_identical` (planned): the served surface reads byte-identical through the declaration module alone and through the aggregator's reachable modules.
- `CONN-SPARK-MCP-CONNECTOR-CONTENT-R005`: `tests/test_link_emission.py::test_the_driver_record_mints_the_shared_host_key_through_the_contract` — the driver record mints the shared host key through the contract normalizer; `tests/test_link_emission.py::test_an_unusable_host_refuses_that_edge_only` — a `hostPort` with no usable host refuses that edge only and the run completes; `tests/test_link_emission.py::test_the_served_declaration_reads_back_with_its_edge` — the served `connector://resources` declaration reads back end to end with the edge.


## Failure modes

| Row | Invalid input | Missing dependency | Concurrency or race | Partial failure | Retry and idempotency | Timeout or limit | Authz boundary | Upgrade, migration, rollback |
|---|---|---|---|---|---|---|---|---|
| `CONN-SPARK-MCP-CONNECTOR-CONTENT-R003` | n/a: the row reads a manifest and a lock, it takes no input | n/a: the dependency set is fixed by pyproject.toml | n/a: resolution is single-threaded at build time | n/a: the manifest and the lock resolve whole or not at all | n/a: reading them is a pure read | n/a: no I/O beyond the local files | n/a: the row holds no credential | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R003` (the bound test fails when a pin leaves the 0.17 line or the lock resolves another line) |
| `CONN-SPARK-MCP-CONNECTOR-CONTENT-R004` | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R004` (a malformed aggregator re-export refuses at the reader, naming the module and the line). | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R004` (the reader follows the aggregator's in-package imports; without the reachable modules it reads nothing rather than a partial surface). | n/a: the audit reads the package offline and holds no shared state. | n/a: the audit reads every reachable module in one run and reports all gaps at once. | n/a: the read is deterministic over the package content. | n/a: the read sets no limit and walks the package only. | n/a: the audit reads the package and holds no credentials. | n/a: the re-export is a module shape inside the package; a rollback restores the single-module declaration file. |
| `CONN-SPARK-MCP-CONNECTOR-CONTENT-R005` | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R005` (a record whose `hostPort` normalizes to no usable host — a loopback, a non-network scheme or a malformed value — refuses that edge with LINK_KEY_INVALID and keeps its other edges). | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R005` (the source follows the declared `spark-applications` parent; an undeclared parent or a fan-out cycle fails the run with its stable reason before any child call). | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R005` (the runner sweeps one scope per application id in parent order; records digest per record id, so an unchanged record is never resubmitted). | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R005` (one refused key never fails the run: the refusal is counted in the report and the record keeps its other edges). | n/a: a full sync resubmits changed records; unchanged records are skipped by their stored digest. | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R005` (the fan-out is bounded by the runner's fan-out budget; exceeding it fails the run with reason fan_out_exceeded). | n/a: the source reads through the connector's own read-only tool and holds no credential. | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R005` (the edge is a declaration entry; a rollback removes the source and the served surface loses the edge with it). |
| `CONN-SPARK-MCP-CONNECTOR-CONTENT-R006` | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R006` (an empty sentence or a broken palette color refuses, named by the bound test) | n/a: the bound test reads no external service | n/a: one test process reads the files | n/a: validation refuses before any upload | n/a: the suite reruns identically | n/a: the suite bounds the run | n/a: the test reads the checkout only | n/a: no state persists between releases |
| `CONN-SPARK-MCP-CONNECTOR-CONTENT-R007` | `CONN-SPARK-MCP-CONNECTOR-CONTENT-R007` (a stale digest refuses before any upload) | n/a: the README holds a plain release URL | n/a: one release cuts per version | n/a: a missing asset fails the release procedure | n/a: cutting the release is idempotent | n/a: the release procedure bounds the run | n/a: only the owner cuts a release | n/a: a removed release fails the embed check |
