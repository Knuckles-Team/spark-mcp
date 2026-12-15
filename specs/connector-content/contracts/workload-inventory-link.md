# Seam: the workload-inventory-link peer edge (SCION-SOURCE-INGEST-R926.3)

Provider: scion-sdk SCION-SOURCE-INGEST-R926.3
Consumer: spark-mcp CONN-SPARK-MCP-CONNECTOR-CONTENT-R005

## Wire shape

The connector declares one edge on its executor source:
`relationship` `hasLinkKey`, `target_field` `hostPort`, `contract`
`workload-inventory-link`, `role` `peer`. For each record the SDK runner
resolves `target_field` on the record, normalizes the value through the
contract's own key function (`scion_sdk.links.normalize_key` for contract
`workload-inventory-link`: lower-case, port and trailing dot removed; a
non-network host or a loopback has no host), and emits the record entity
plus a `LinkKey` entity `linkkey:workload-inventory-link:<key>` carrying
the contract and the key, with one `hasLinkKey` relationship between
them. The record type must be one of the contract's peer classes;
`SparkApplication` is.

## Refusal codes

A value that normalizes to no usable key refuses that one edge with
`LINK_KEY_INVALID`: the refusal is counted in the run report
(`link_refusals`, bounded samples naming the record id, the code and the
contract) and the record keeps its other edges; the run completes. A
declaration whose contract, role or record type the registry refuses
fails at declaration load, before any sync starts.

## Authoritative types

The contract registry, the key normalizer and the runner: scion-sdk
`SCION-SOURCE-INGEST-R926.3` (`scion_sdk.links`, `scion_sdk.ingest`).
The declaration and its bound tests: spark-mcp
`CONN-SPARK-MCP-CONNECTOR-CONTENT-R005` (`tests/test_link_emission.py`).

## Test vectors

`tests/test_link_emission.py::test_the_driver_record_mints_the_shared_host_key_through_the_contract`
(recorded real-shape executors listing: the driver record's mixed-case
`hostPort` with a trailing dot mints the lower-case host key),
`tests/test_link_emission.py::test_an_unusable_host_refuses_that_edge_only`
(a loopback `hostPort` refuses its edge while the run completes),
`tests/test_link_emission.py::test_the_served_declaration_reads_back_with_its_edge`
(the served `connector://resources` declaration parses back with the
edge).
