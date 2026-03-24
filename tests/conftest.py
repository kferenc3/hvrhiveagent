"""
Shared helpers and fixtures for hvrhiveagent tests.
"""
import pytest
from unittest.mock import MagicMock
import hvrhiveagent


def make_options(tables=None, table_base_names=None):
    opts = hvrhiveagent.Options()
    opts.tables = tables or ['orders']
    opts.table_base_names = table_base_names or ['orders']
    opts.partition_keys = ''
    opts.distribution_keys = ''
    opts.default_partition = False
    opts.isdeleted = ''
    opts.integ_tstamp = ''
    opts.staging_hvr = 'hdfs://namenode:8020/staging/hvr'
    opts.staging_db = 'hdfs://namenode:8020/staging/db'
    opts.hub = 'hvrhub'
    opts.channel = 'mychannel'
    opts.table_keys = {'orders': ['id']}
    opts.connections = hvrhiveagent.Connections()
    opts.connections.hive = MagicMock()
    opts.connections.hive.database = 'mydb'
    opts.connections.hive.cursor = MagicMock()
    opts.connections.hvr6 = MagicMock()
    opts.connections.hdfs = MagicMock()
    opts.files = ['']
    opts.mode = 'integ_end'
    opts.verify_ssl = True
    return opts


def make_hvr_client(monkeypatch, decrypted_connect):
    client = hvrhiveagent.HvrClient.__new__(hvrhiveagent.HvrClient)
    client.connection_string = "encrypted"

    def fake_pwd_en_de_crypt(msg, mode):
        if mode == "decrypt":
            return decrypted_connect
        if mode == "encrypt":
            return f"enc({msg})"
        raise AssertionError(f"Unexpected mode: {mode}")

    monkeypatch.setattr(client, "pwd_en_de_crypt", fake_pwd_en_de_crypt)
    return client


def make_hive_client(monkeypatch, decrypted_connect):
    client = hvrhiveagent.HiveClient.__new__(hvrhiveagent.HiveClient)
    client.connection_string = "encrypted"

    def fake_pwd_en_de_crypt(msg, mode):
        if mode == "decrypt":
            return decrypted_connect
        if mode == "encrypt":
            return f"enc({msg})"
        raise AssertionError(f"Unexpected mode: {mode}")

    monkeypatch.setattr(client, "pwd_en_de_crypt", fake_pwd_en_de_crypt)
    return client


def make_tablespec(tbl, tbl_name, col_dict, internal=True, burst=False):
    return hvrhiveagent.Tablespec(
        tbl=tbl,
        tbl_name=tbl_name,
        internal=internal,
        burst=burst,
        col_dict=col_dict,
    )


def make_src_tgt_for_merge():
    src = make_tablespec(
        'orders', 'orders__b',
        {'id': 'int', 'name': 'varchar(255)', 'hvr_change_op': 'int',
         'hvr_change_sequence': 'varchar(45)', 'hvr_change_time': 'timestamp'},
        internal=True, burst=True,
    )
    tgt = make_tablespec(
        'orders', 'orders',
        {'id': 'int', 'name': 'varchar(255)'},
        internal=True, burst=False,
    )
    return src, tgt


def base_env(monkeypatch, tables='orders', extra=None):
    """Set up a minimal valid environment for process_args."""
    env = {
        'HVR_TBL_NAMES': tables,
        'HVR_BASE_NAMES': tables,
        'HVR_FILE_NAMES': '',
        'HVR_TBL_KEYS': 'id',
        'HVR_COL_NAMES': '',
        'HVR_FILE_LOC': 'hdfs://namenode:8020/staging/hvr',
        'HVR_HIVEAGENT_STAGINGDB': 'hdfs://namenode:8020/staging/db',
        'HVR_HIVEAGENT_HVRCONNECT': 'enc_hvr',
        'HVR_HIVEAGENT_HIVECONNECT': 'enc_hive',
        'HDFS_HOST': 'hdfs-namenode',
        'HDFS_PORT': '9000',
        'HVR_HIVEAGENT_TRACE': '0',
    }
    if extra:
        env.update(extra)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    optional_vars = ['HVR_HIVEAGENT_VERIFYSSL', 'HVR_HIVEAGENT_DISTKEYS',
                     'HVR_HIVEAGENT_PARTKEYS', 'HVR_HOME', 'HVR_CONFIG',
                     'HVR_TMP', 'HVR_HUB']
    for var in optional_vars:
        if var not in env:
            monkeypatch.delenv(var, raising=False)


def mock_clients(monkeypatch):
    mock_hvr = MagicMock()
    mock_hive = MagicMock()
    mock_hive.username = 'testuser'
    mock_hive.database = 'mydb'
    mock_hdfs = MagicMock()
    monkeypatch.setattr(hvrhiveagent, 'HvrClient', MagicMock(return_value=mock_hvr))
    monkeypatch.setattr(hvrhiveagent, 'HiveClient', MagicMock(return_value=mock_hive))
    monkeypatch.setattr(hvrhiveagent, 'HdfsClient', MagicMock(return_value=mock_hdfs))
    return mock_hvr, mock_hive, mock_hdfs
