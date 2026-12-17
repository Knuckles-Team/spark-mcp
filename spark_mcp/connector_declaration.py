"""What Spark provides to the core (SCION-CONNECTOR-CONTROL-R075.9).

Declared in typed code; the served ``connector://resources`` is derived from it.
"""

from __future__ import annotations

from scion_sdk.manifest.connector_declaration import (
    ConnectorDeclaration,
)

from scion_sdk.manifest.connector_profile import (
    ConnectorProfile,
    ProfileExample,
    ProfilePurpose,
    ProfileSetting,
)

PROFILE = ConnectorProfile(
    sentence=(
        "Run SQL and read tables on a Spark cluster, watch its applications, jobs and stages, "
        "and run recorded data transforms."
    ),
    asks=(
        "Run SELECT region, count(*) FROM sales.orders GROUP BY region and show me the rows.",
        "What columns does the sales.orders table have, and how many rows does it hold?",
        "Which Spark applications ran today, and which stages of the slowest one took the longest?",
    ),
    example=ProfileExample(
        tool="spark_list_databases",
        arguments={},
        text="Lists the databases of the current Spark catalog; nothing is changed.",
    ),
    purposes=(
        ProfilePurpose(
            purpose="SQL and table reads",
            can_do="Run a SQL statement, read rows from a table, count and summarise them, and show the query plan.",
            tools=(
                "spark_sql",
                "spark_explain_query",
                "spark_query_table",
                "spark_count_rows",
                "spark_describe",
                "spark_summarize_table",
            ),
        ),
        ProfilePurpose(
            purpose="Catalog",
            can_do="List catalogs, databases, tables, columns and functions, and show the current catalog.",
            tools=(
                "spark_list_catalogs",
                "spark_get_current_catalog",
                "spark_list_databases",
                "spark_list_tables",
                "spark_list_columns",
                "spark_list_functions",
                "spark_list_lakekeeper_tables",
            ),
        ),
        ProfilePurpose(
            purpose="Session",
            can_do="Check the Spark session and version, and interrupt the operations running on it.",
            tools=("spark_application_status", "spark_get_version", "spark_cancel"),
        ),
        ProfilePurpose(
            purpose="Applications",
            can_do="List applications, and read an application's environment, executors and background processes.",
            tools=(
                "spark_list_applications",
                "spark_get_application",
                "spark_get_environment",
                "spark_list_executors",
                "spark_list_all_executors",
                "spark_list_processes",
            ),
        ),
        ProfilePurpose(
            purpose="Jobs, stages and tasks",
            can_do="Inspect jobs, stages and tasks of an application, and kill a running job or stage.",
            tools=("spark_*_job", "spark_*_jobs", "spark_*_stage", "spark_*_stages", "spark_*_stage_*"),
        ),
        ProfilePurpose(
            purpose="SQL executions and storage",
            can_do="Read the SQL executions of an application with their plans and metrics, and its persisted RDDs.",
            tools=("spark_*_sql_execution*", "spark_*_storage_rdd*"),
        ),
        ProfilePurpose(
            purpose="Transforms",
            can_do="Run a transform manifest, re-run an earlier run and list the recorded runs.",
            tools=("spark_submit_transform", "spark_rerun_transform", "spark_list_transform_runs"),
        ),
        ProfilePurpose(
            purpose="Lineage",
            can_do="Show the lineage listener configuration and its events.",
            tools=("spark_lineage_*",),
        ),
        ProfilePurpose(
            purpose="Knowledge graph",
            can_do="Load one transform run, with its application and job, into the knowledge graph.",
            tools=("spark_ingest_run",),
        ),
    ),
    settings=(
        ProfileSetting(
            name="SPARK_CONNECT_URL",
            required=True,
            meaning="Address of the Spark Connect server.",
            example="sc://example.com:15002",
        ),
        ProfileSetting(
            name="SPARK_CONNECT_USE_SSL",
            required=False,
            meaning="Use TLS to reach Spark Connect; on by default, set to false only for a plain-text server.",
            example="true",
        ),
        ProfileSetting(
            name="SPARK_UI_URL",
            required=False,
            meaning="Address of the live Spark UI, used to monitor running applications.",
            example="https://example.com:4040",
        ),
        ProfileSetting(
            name="SPARK_HISTORY_URL",
            required=False,
            meaning="Address of the Spark History Server, used to read finished applications.",
            example="https://example.com:18080",
        ),
        ProfileSetting(
            name="SPARK_ENABLE_TRANSFORMS",
            required=False,
            meaning="Set to true to allow running transform manifests; they are refused otherwise.",
            example="true",
        ),
    ),
)

DECLARATION = ConnectorDeclaration.provides_nothing(
    title="Spark",
    profile=PROFILE,
)
