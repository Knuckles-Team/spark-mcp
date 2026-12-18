# Apache Spark

Lists Spark applications, jobs, stages, and executors, runs SQL against catalog tables, and submits or cancels transform runs.

**Ask your agent**

- Which Spark jobs failed in the last day?
- How many rows are in this table?
- Which stages are still running right now?

**Use it through Arbora.** Connect your assistant once with `arbora plugin install --harness <your harness>`,
then ask in plain words, or look for its tools with `find(intent="Apache Spark tools")`. [How to use Arbora](/use/).

**Install it on its own**

```
pip install spark-mcp
```

**What needs your approval.** Anything that changes data asks first, for example `spark_cancel`, `spark_kill_job`, `spark_kill_stage`, `spark_rerun_transform`.
