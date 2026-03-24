"""
Tests for HiveClient.parse_connect_string — Hive connection string parsing,
including direct-host and ZooKeeper-based service discovery.
"""
import pytest
import hvrhiveagent
from conftest import make_hive_client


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
