"""
Tests for SQL statement generation:
  - hvrhiveagent.insert_data  (INSERT … SELECT)
  - hvrhiveagent.merge_data   (MERGE / INSERT / TRUNCATE orchestration)
"""
import pytest
import hvrhiveagent
from conftest import make_options, make_tablespec, make_src_tgt_for_merge


# ---------------------------------------------------------------------------
# insert_data
# ---------------------------------------------------------------------------

def test_insert_data_basic_no_extras(monkeypatch):
    opts = make_options()
    opts.isdeleted = ''
    opts.integ_tstamp = ''
    opts.default_partition = False
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src = make_tablespec('orders', 'orders__bx',
                         {'id': 'int', 'name': 'varchar(255)', 'hvr_change_time': 'timestamp'})
    tgt = make_tablespec('orders', 'orders',
                         {'id': 'int', 'name': 'varchar(255)'})

    stmt = hvrhiveagent.insert_data(src, tgt)
    assert 'INSERT INTO `orders`' in stmt
    assert '`id`' in stmt
    assert '`name`' in stmt
    assert 'hvr_is_deleted' not in stmt
    assert 'partition_date' not in stmt


def test_insert_data_with_isdeleted(monkeypatch):
    opts = make_options()
    opts.isdeleted = 'hvr_is_deleted'
    opts.integ_tstamp = ''
    opts.default_partition = False
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src = make_tablespec('orders', 'orders__bx', {'id': 'int', 'hvr_change_time': 'timestamp'})
    tgt = make_tablespec('orders', 'orders', {'id': 'int', 'hvr_is_deleted': 'smallint'})

    stmt = hvrhiveagent.insert_data(src, tgt)
    assert '`hvr_is_deleted`' in stmt
    assert ', 0' in stmt


def test_insert_data_with_integ_tstamp(monkeypatch):
    opts = make_options()
    opts.isdeleted = ''
    opts.integ_tstamp = 'hvr_change_time'
    opts.default_partition = False
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src = make_tablespec('orders', 'orders__bx', {'id': 'int', 'hvr_change_time': 'timestamp'})
    tgt = make_tablespec('orders', 'orders', {'id': 'int', 'hvr_change_time': 'timestamp'})

    stmt = hvrhiveagent.insert_data(src, tgt)
    assert '`hvr_change_time`' in stmt


def test_insert_data_with_default_partition(monkeypatch):
    opts = make_options()
    opts.isdeleted = ''
    opts.integ_tstamp = ''
    opts.default_partition = True
    opts.partition_keys = ''
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src = make_tablespec('orders', 'orders__bx', {'id': 'int', 'hvr_change_time': 'timestamp'})
    tgt = make_tablespec('orders', 'orders', {'id': 'int'})

    stmt = hvrhiveagent.insert_data(src, tgt)
    assert '`partition_date`' in stmt
    assert 'CAST(`hvr_change_time` AS DATE)' in stmt


def test_insert_data_all_extras_combined(monkeypatch):
    opts = make_options()
    opts.isdeleted = 'hvr_is_deleted'
    opts.integ_tstamp = 'hvr_change_time'
    opts.default_partition = True
    opts.partition_keys = ''
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src = make_tablespec('orders', 'orders__bx', {'id': 'int', 'hvr_change_time': 'timestamp'})
    tgt = make_tablespec('orders', 'orders',
                         {'id': 'int', 'hvr_is_deleted': 'smallint', 'hvr_change_time': 'timestamp'})

    stmt = hvrhiveagent.insert_data(src, tgt)
    assert '`hvr_is_deleted`' in stmt
    assert '`hvr_change_time`' in stmt
    assert '`partition_date`' in stmt
    assert 'CAST(`hvr_change_time` AS DATE)' in stmt


# ---------------------------------------------------------------------------
# merge_data
# ---------------------------------------------------------------------------

def test_merge_data_missing_table_key_raises(monkeypatch):
    opts = make_options()
    opts.table_keys = {}
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src, tgt = make_src_tgt_for_merge()
    with pytest.raises(KeyError):
        hvrhiveagent.merge_data(src, tgt)


def test_merge_data_empty_on_clause_raises(monkeypatch):
    opts = make_options()
    opts.table_keys = {'orders': ['non_existent_key']}
    opts.isdeleted = ''
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src = make_tablespec('orders', 'orders__b',
                         {'id': 'int', 'hvr_change_op': 'int', 'hvr_change_sequence': 'varchar(45)'})
    tgt = make_tablespec('orders', 'orders', {'id': 'int'})
    opts.connections.hive.cursor.fetchone.return_value = (0, 0, 0, 0, 0)

    with pytest.raises(ValueError, match="Cannot build MERGE ON clause"):
        hvrhiveagent.merge_data(src, tgt)


def test_merge_data_no_truncates_hard_delete(monkeypatch):
    opts = make_options()
    opts.isdeleted = ''
    opts.integ_tstamp = ''
    opts.default_partition = False
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src, tgt = make_src_tgt_for_merge()
    cursor = opts.connections.hive.cursor
    cursor.fetchone.side_effect = [(1, 0, 2, 1, 0), (1, 0, 2, 1)]

    hvrhiveagent.merge_data(src, tgt)

    calls = [str(c) for c in cursor.execute.call_args_list]
    assert any('MERGE INTO' in c and 'WHEN MATCHED THEN DELETE' in c for c in calls)
    assert any('MERGE INTO' in c and 'WHEN NOT MATCHED THEN INSERT' in c for c in calls)
    assert any('TRUNCATE TABLE' in c and 'orders__b' in c for c in calls)


def test_merge_data_no_truncates_soft_delete(monkeypatch):
    opts = make_options()
    opts.isdeleted = 'hvr_is_deleted'
    opts.integ_tstamp = ''
    opts.default_partition = False
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src, tgt = make_src_tgt_for_merge()
    tgt.col_dict['hvr_is_deleted'] = 'smallint'
    cursor = opts.connections.hive.cursor
    cursor.fetchone.side_effect = [(1, 0, 2, 1, 0), (1, 0, 2, 1)]

    hvrhiveagent.merge_data(src, tgt)

    calls = [str(c) for c in cursor.execute.call_args_list]
    assert any('MERGE INTO' in c and 'UPDATE SET' in c and 'hvr_is_deleted' in c for c in calls)


def test_merge_data_no_truncates_soft_delete_with_integ_tstamp(monkeypatch):
    opts = make_options()
    opts.isdeleted = 'hvr_is_deleted'
    opts.integ_tstamp = 'hvr_change_time'
    opts.default_partition = False
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src, tgt = make_src_tgt_for_merge()
    tgt.col_dict['hvr_is_deleted'] = 'smallint'
    tgt.col_dict['hvr_change_time'] = 'timestamp'
    cursor = opts.connections.hive.cursor
    cursor.fetchone.side_effect = [(1, 0, 2, 1, 0), (1, 0, 2, 1)]

    hvrhiveagent.merge_data(src, tgt)

    calls = [str(c) for c in cursor.execute.call_args_list]
    assert any('hvr_is_deleted' in c and 'hvr_change_time' in c for c in calls)


def test_merge_data_truncates_hard_delete(monkeypatch):
    opts = make_options()
    opts.isdeleted = ''
    opts.integ_tstamp = ''
    opts.default_partition = False
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src, tgt = make_src_tgt_for_merge()
    cursor = opts.connections.hive.cursor
    cursor.fetchone.side_effect = [
        (0, 0, 2, 1, 1),   # initial stats: truncates=1
        ('seq_123',),       # trunc_seq
        (0, 0, 2, 1),       # post-trunc stats
    ]

    hvrhiveagent.merge_data(src, tgt)

    calls = [str(c) for c in cursor.execute.call_args_list]
    assert any('TRUNCATE TABLE' in c and 'orders__b' not in c and 'orders' in c for c in calls)
    assert any('MERGE INTO' in c and 'WHEN NOT MATCHED THEN INSERT' in c for c in calls)
    assert any('MERGE INTO' in c and 'WHEN MATCHED THEN DELETE' in c for c in calls)
    assert any('TRUNCATE TABLE' in c and 'orders__b' in c for c in calls)


def test_merge_data_truncates_soft_delete(monkeypatch):
    opts = make_options()
    opts.isdeleted = 'hvr_is_deleted'
    opts.integ_tstamp = ''
    opts.default_partition = False
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src, tgt = make_src_tgt_for_merge()
    tgt.col_dict['hvr_is_deleted'] = 'smallint'
    cursor = opts.connections.hive.cursor
    cursor.fetchone.side_effect = [
        (0, 0, 2, 1, 1),
        ('seq_456',),
        (0, 0, 2, 1),
    ]

    hvrhiveagent.merge_data(src, tgt)

    calls = [str(c) for c in cursor.execute.call_args_list]
    assert any('MERGE INTO' in c and 'UPDATE SET' in c and 'hvr_is_deleted' in c for c in calls)


def test_merge_data_final_call_truncates_burst_table(monkeypatch):
    opts = make_options()
    opts.isdeleted = ''
    opts.integ_tstamp = ''
    opts.default_partition = False
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    src, tgt = make_src_tgt_for_merge()
    cursor = opts.connections.hive.cursor
    cursor.fetchone.side_effect = [(0, 0, 2, 1, 0), (0, 0, 2, 1)]

    hvrhiveagent.merge_data(src, tgt)

    last_call = str(cursor.execute.call_args_list[-1])
    assert 'TRUNCATE TABLE' in last_call
    assert 'orders__b' in last_call
