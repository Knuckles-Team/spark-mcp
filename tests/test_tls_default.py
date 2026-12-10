"""TLS-default Spark Connect and the plaintext-identity refusal.

Row ``CONN-SPARK-MCP-SPARK4-R006``: the unset setting selects TLS, the explicit
opt-out warns once per process, and the identity token over plaintext refuses
with ``PLAINTEXT_IDENTITY_REFUSED``.
"""

import logging

import pytest
from scion_sdk.exceptions import AuthError

import spark_mcp.auth as auth_module
from spark_mcp.api.api_client_spark import SparkApi


@pytest.fixture(autouse=True)
def _reset_warn_flag(monkeypatch):
    """Every test gets a fresh once-per-process opt-out warning flag."""
    monkeypatch.setattr(auth_module, "_plaintext_optout_warned", False)
    yield
    monkeypatch.setattr(auth_module, "_plaintext_optout_warned", False)


@pytest.mark.spec("CONN-SPARK-MCP-SPARK4-R006")
def test_tls_default_and_plaintext_identity_refusal(monkeypatch, caplog):
    # The unset setting selects TLS.
    monkeypatch.delenv("SPARK_CONNECT_USE_SSL", raising=False)
    monkeypatch.delenv("SPARK_CONNECT_ATTACH_IDENTITY_TOKEN", raising=False)
    client = auth_module.get_client()
    assert client.use_ssl is True

    # The explicit opt-out selects plaintext and warns once per process.
    monkeypatch.setenv("SPARK_CONNECT_USE_SSL", "false")
    with caplog.at_level(logging.WARNING, logger="spark_mcp.auth"):
        client = auth_module.get_client()
        assert client.use_ssl is False
        # A second build in the same process does not repeat the warning.
        auth_module.get_client()
    warnings = [r for r in caplog.records if "plaintext" in r.getMessage().lower()]
    assert len(warnings) == 1

    # The identity token over plaintext refuses with PLAINTEXT_IDENTITY_REFUSED.
    plaintext_client = SparkApi(
        remote_url="sc://spark-connect.example:15002",
        attach_identity_token=True,
        use_ssl=False,
        identity_token_provider=lambda: "tok",
    )
    with pytest.raises(AuthError, match="PLAINTEXT_IDENTITY_REFUSED"):
        plaintext_client._build_remote_uri()

    # Over TLS the identity token attaches (no refusal).
    tls_client = SparkApi(
        remote_url="sc://spark-connect.example:15002",
        attach_identity_token=True,
        use_ssl=True,
        identity_token_provider=lambda: "tok",
    )
    uri = tls_client._build_remote_uri()
    assert "use_ssl=true" in uri
    assert "token=tok" in uri
