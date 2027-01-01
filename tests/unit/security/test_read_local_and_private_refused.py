"""READ_* must not reach this server's own files or network unless the deployment
opts in with ALLOW_LOCAL_READS (opteryx/config.py). Off: a local path is refused at
bind time, and an http(s) peer that is not a public address is refused natively at
connect time (so redirects and DNS tricks cannot reach it either). A PostgreSQL
workspace's host is checked the same way.
"""

import os
import socket
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from opteryx import config
from opteryx.compiled.http_client import HttpClient
from opteryx.operators._operators import pg_describe_statement


def test_local_read_refused_when_not_allowed(monkeypatch):
    monkeypatch.setattr(config, "ALLOW_LOCAL_READS", False)
    with pytest.raises(PermissionError, match="ALLOW_LOCAL_READS"):
        list(opteryx.session().execute_to_morsels(
            "SELECT * FROM READ_PARQUET('testdata/missions/space_missions.parquet')"
        ))


def test_local_read_allowed_when_opted_in(monkeypatch):
    monkeypatch.setattr(config, "ALLOW_LOCAL_READS", True)
    morsels = list(opteryx.session().execute_to_morsels(
        "SELECT COUNT(*) FROM READ_PARQUET('testdata/missions/space_missions.parquet')"
    ))
    assert morsels


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1:9/x",        # loopback
        "http://169.254.169.254/x",    # cloud metadata (link-local)
        "http://10.0.0.1:9/x",         # RFC 1918
        "http://[::1]:9/x",            # IPv6 loopback
    ],
)
def test_http_client_refuses_non_public_peer(url):
    client = HttpClient(max_connections=1, deny_private_addresses=True)
    with pytest.raises(Exception, match="non-public address"):
        client.head(url)


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "169.254.169.254", "10.0.0.1", "::1"])
def test_postgres_refuses_non_public_host(host, monkeypatch):
    monkeypatch.setattr(config, "ALLOW_LOCAL_READS", False)
    server = {"host": host, "port": 9, "dbname": "d", "user": "u", "password": "p"}
    with pytest.raises(RuntimeError, match="non-public address"):
        pg_describe_statement(server, "SELECT 1")


def test_postgres_reaches_a_local_server_when_opted_in(monkeypatch):
    monkeypatch.setattr(config, "ALLOW_LOCAL_READS", True)
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(10)
        server = {"host": "127.0.0.1", "port": listener.getsockname()[1], "dbname": "d",
                  "user": "u", "password": "p", "timeout_s": 1}
        with pytest.raises(RuntimeError):  # nothing answers, but the connection is made
            pg_describe_statement(server, "SELECT 1")
        listener.accept()[0].close()


@pytest.mark.live  # HEADs a real public object on storage.googleapis.com
def test_http_client_allows_public_peer_when_denying_private():
    # Regression: with a poll() libcurl (select fd limit 0) the guard refused EVERY
    # socket as "fd N >= 0" whenever deny_private_addresses was on.
    client = HttpClient(max_connections=1, deny_private_addresses=True)
    assert client.head("https://storage.googleapis.com/opteryx/rugo_examples%2Fspace_missions.parquet")


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
