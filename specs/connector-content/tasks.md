# CONN-SPARK-MCP-CONNECTOR-CONTENT — Implementation tasks

Governing spec: [spec.md](spec.md). Design: [plan.md](plan.md). Rows: [requirements.md](requirements.md).

Each task line reads `- [ ] T001 [P] [US1] <ID>-R012.4 description`. Tasks run producer first; a checked task has landed.

- [x] T001 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R001 Default content.
- [x] T002 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R002 The pack extends only the core ontology.
- [x] T003 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R003 Run on the scion-sdk the connector declares: bind the installed-version test.
- [ ] T004 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R004 Serve the surface through the package aggregator: keep the declaration module as the re-export, keep the served surface byte-identical and bind the differential test.
- [x] T005 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R003 Run on the scion-sdk the connector declares: bind the installed-version test.
- [x] T006 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R005 Driver host fan-out: declare the executor-hosts source over the executors read, emit the workload-inventory-link peer edge, and bind the emission, refusal and read-back tests.
- [ ] T007 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R006 Data analyst agent: answer questions from lakehouse tables with bounded reads.
- [ ] T008 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R007 Data engineer agent: build and rerun governed transforms on lakehouse tables.
- [ ] T009 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R008 Spark operator agent.
- [ ] T010 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R009 Platform reliability engineer agent: find why Spark work is slow or failing and stop runaway work.
- [ ] T011 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R010 The connector declares what it provides to the core.
- [ ] T012 [US1] CONN-SPARK-MCP-CONNECTOR-CONTENT-R011 Every hand-written tool states its effect: read, write or destructive.
