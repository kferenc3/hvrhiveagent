"""
Tests for HiveClient — connection string parsing and __init__ / init_connection behaviour.
"""
import os
import tempfile
import pytest
from unittest.mock import MagicMock, patch
import hvrhiveagent
from conftest import make_hive_client, make_options


# ---------------------------------------------------------------------------
# Direct host
# ---------------------------------------------------------------------------

def test_direct_host_with_password(monkeypatch):
    client = make_hive_client(monkeypatch, "hivehost 10000 mydb myuser mypassword")
    result = client.parse_connect_string()
    assert result['host'] == 'hivehost'
    assert result['port'] == 10000
    assert result['database'] == 'mydb'
    assert result['username'] == 'myuser'
    assert result['password'] == 'enc(mypassword)'


def test_direct_host_without_password(monkeypatch):
    client = make_hive_client(monkeypatch, "hivehost 10000 mydb myuser")
    result = client.parse_connect_string()
    assert result['host'] == 'hivehost'
    assert result['port'] == 10000
    assert result['database'] == 'mydb'
    assert result['username'] == 'myuser'
    assert 'password' not in result


def test_single_quoted_args_unquoted(monkeypatch):
    client = make_hive_client(monkeypatch, "'hivehost' 10000 mydb myuser")
    result = client.parse_connect_string()
    assert result['host'] == 'hivehost'
    assert result['username'] == 'myuser'


def test_wrong_arg_count_raises(monkeypatch):
    client = make_hive_client(monkeypatch, "hivehost 10000 mydb")
    with pytest.raises(ValueError, match="Expecting Hive connection"):
        client.parse_connect_string()


def test_empty_decrypt_result_raises(monkeypatch):
    client = make_hive_client(monkeypatch, "")
    with pytest.raises(ValueError, match="Invalid connection string"):
        client.parse_connect_string()


# ---------------------------------------------------------------------------
# ZooKeeper service discovery
# ---------------------------------------------------------------------------

def test_zookeeper_missing_env_var_raises(monkeypatch):
    client = make_hive_client(monkeypatch, "zookeeper 10000 default_db user pass")
    monkeypatch.delenv("HVR_HIVEAGENT_ZOOKEEPER", raising=False)

    with pytest.raises(ValueError, match="HVR_HIVEAGENT_ZOOKEEPER"):
        client.parse_connect_string()


def test_zookeeper_selects_host_from_node_data(monkeypatch):
    client = make_hive_client(monkeypatch, "zookeeper 10000 default_db user pass")
    monkeypatch.setenv("HVR_HIVEAGENT_ZOOKEEPER", "zk1:2181")

    class FakeKazooClient:
        last_instance = None

        def __init__(self, hosts, read_only):
            self.hosts = hosts
            self.read_only = read_only
            self.started = False
            self.stopped = False
            FakeKazooClient.last_instance = self

        def start(self):
            self.started = True

        def get_children(self, path):
            assert path == "hiveserver2"
            return ["servernode1"]

        def get(self, path):
            data = b"hive.server2.instance.uri=hs2:10000;version=1"
            return (data, None)

        def stop(self):
            self.stopped = True

    monkeypatch.setattr(hvrhiveagent, "KazooClient", FakeKazooClient)
    monkeypatch.setattr(hvrhiveagent.random, "choice", lambda seq: seq[0])

    result = client.parse_connect_string()

    assert result["host"] == "hs2"
    assert result["port"] == 10000
    assert result["database"] == "default_db"
    assert result["username"] == "user"
    assert result["password"] == "enc(pass)"
    assert FakeKazooClient.last_instance.started is True
    assert FakeKazooClient.last_instance.stopped is True


# ---------------------------------------------------------------------------
# __init__ — database selection and options wiring
# ---------------------------------------------------------------------------

def _make_full_client(monkeypatch, decrypted_connect, opts):
    """Construct a HiveClient via __init__ with a mocked connection."""
    mock_conn = MagicMock()
    mock_conn.cursor.return_value = MagicMock()
    monkeypatch.setattr(hvrhiveagent, "hive_connect", lambda **_: mock_conn)
    with patch.object(hvrhiveagent.HiveClient, "pwd_en_de_crypt", return_value=decrypted_connect):
        return hvrhiveagent.HiveClient("encrypted", opts)


def test_database_falls_back_to_parsed_when_hive_db_empty(monkeypatch):
    opts = make_options()
    opts.verify_ssl = True
    opts.hive_db = ""
    monkeypatch.setattr(hvrhiveagent, "CA_TRUSTSTORE_PATH", "/dev/null")
    client = _make_full_client(monkeypatch, "hivehost 10000 parsed_db myuser", opts)
    assert client.database == "parsed_db"


def test_hive_db_overrides_parsed_database(monkeypatch):
    opts = make_options()
    opts.verify_ssl = True
    opts.hive_db = "override_db"
    monkeypatch.setattr(hvrhiveagent, "CA_TRUSTSTORE_PATH", "/dev/null")
    client = _make_full_client(monkeypatch, "hivehost 10000 parsed_db myuser", opts)
    assert client.database == "override_db"


def test_init_connection_uses_verify_ssl_string_as_cert_path(monkeypatch, tmp_path):
    cert = tmp_path / "ca.pem"
    cert.write_text("fake cert")
    opts = make_options()
    opts.verify_ssl = str(cert)
    opts.hive_db = ""
    client = _make_full_client(monkeypatch, "hivehost 10000 mydb myuser", opts)
    assert client.options.verify_ssl == str(cert)


def test_init_connection_falls_back_to_ca_truststore_when_verify_ssl_is_bool(monkeypatch, tmp_path):
    cert = tmp_path / "ca.pem"
    cert.write_text("fake cert")
    opts = make_options()
    opts.verify_ssl = True
    opts.hive_db = ""
    monkeypatch.setattr(hvrhiveagent, "CA_TRUSTSTORE_PATH", str(cert))
    client = _make_full_client(monkeypatch, "hivehost 10000 mydb myuser", opts)
    assert client.options.verify_ssl is True
