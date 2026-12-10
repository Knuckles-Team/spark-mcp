"""Import-time smoke test — every module in the package must import cleanly."""


def test_startup():
    import spark_mcp.api_client
    import spark_mcp.auth
    import spark_mcp.kg_ingest
    import spark_mcp.mcp_server
    import spark_mcp.models
