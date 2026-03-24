"""
Tests for Hive DDL / DML helpers:
  - hvrhiveagent.table_exists
  - hvrhiveagent.describe_table
  - hvrhiveagent.compare_definition
  - hvrhiveagent.drop_and_recreate
"""
import hvrhiveagent
from conftest import make_options, make_tablespec


# ---------------------------------------------------------------------------
# table_exists
# ---------------------------------------------------------------------------

def test_table_exists_returns_false_when_no_rows(monkeypatch):
    opts = make_options()
    opts.connections.hive.cursor.fetchone.return_value = None
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    assert hvrhiveagent.table_exists('mydb', 'orders') is False
    opts.connections.hive.cursor.execute.assert_called_once()


def test_table_exists_returns_true_when_row_present(monkeypatch):
    opts = make_options()
    opts.connections.hive.cursor.fetchone.return_value = ('orders',)
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    assert hvrhiveagent.table_exists('mydb', 'orders') is True


# ---------------------------------------------------------------------------
# describe_table
# ---------------------------------------------------------------------------

def test_describe_table_filters_out_comment_rows(monkeypatch):
    opts = make_options()
    opts.connections.hive.cursor.fetchall.return_value = [
        ('id', 'int', ''),
        ('name', 'varchar(255)', ''),
        ('# col_name', 'data_type', 'comment'),
        ('# Partition Information', '', ''),
        ('', '', ''),
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    result = hvrhiveagent.describe_table('mydb', 'orders')
    assert 'id' in result
    assert 'name' in result
    assert '# col_name' not in result
    assert '' not in result


def test_describe_table_returns_name_to_type_dict(monkeypatch):
    opts = make_options()
    opts.connections.hive.cursor.fetchall.return_value = [
        ('id', 'int', ''),
        ('amount', 'decimal(10,2)', ''),
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    result = hvrhiveagent.describe_table('mydb', 'orders')
    assert result == {'id': 'int', 'amount': 'decimal(10,2)'}


# ---------------------------------------------------------------------------
# compare_definition
# ---------------------------------------------------------------------------

def test_compare_definition_table_not_exists_returns_1(monkeypatch):
    opts = make_options()
    opts.connections.hive.cursor.fetchone.return_value = None
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    spec = make_tablespec('orders', 'orders', {'id': 'int'})
    assert hvrhiveagent.compare_definition(spec) == 1


def test_compare_definition_all_cols_match_returns_0(monkeypatch):
    opts = make_options()
    opts.connections.hive.cursor.fetchone.return_value = ('orders',)
    opts.connections.hive.cursor.fetchall.return_value = [
        ('id', 'int', ''),
        ('name', 'varchar(255)', ''),
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    spec = make_tablespec('orders', 'orders', {'id': 'int', 'name': 'varchar(255)'})
    assert hvrhiveagent.compare_definition(spec) == 0


def test_compare_definition_type_mismatch_returns_2(monkeypatch):
    opts = make_options()
    opts.connections.hive.cursor.fetchone.return_value = ('orders',)
    opts.connections.hive.cursor.fetchall.return_value = [
        ('id', 'bigint', ''),   # DB has bigint, spec expects int
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    spec = make_tablespec('orders', 'orders', {'id': 'int'})
    assert hvrhiveagent.compare_definition(spec) == 2


def test_compare_definition_extra_db_col_not_in_spec_returns_2(monkeypatch):
    opts = make_options()
    opts.connections.hive.cursor.fetchone.return_value = ('orders',)
    opts.connections.hive.cursor.fetchall.return_value = [
        ('id', 'int', ''),
        ('extra_col', 'varchar(255)', ''),
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    spec = make_tablespec('orders', 'orders', {'id': 'int'})
    assert hvrhiveagent.compare_definition(spec) == 2


def test_compare_definition_spec_col_missing_from_db_returns_2(monkeypatch):
    opts = make_options()
    opts.connections.hive.cursor.fetchone.return_value = ('orders',)
    opts.connections.hive.cursor.fetchall.return_value = [
        ('id', 'int', ''),
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    spec = make_tablespec('orders', 'orders', {'id': 'int', 'missing_col': 'varchar(255)'})
    assert hvrhiveagent.compare_definition(spec) == 2


# ---------------------------------------------------------------------------
# drop_and_recreate
# ---------------------------------------------------------------------------

def test_drop_and_recreate_executes_drop_then_create(monkeypatch):
    opts = make_options()
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    spec = make_tablespec('orders', 'orders', {'id': 'int'})
    spec.create_stmt = "CREATE TABLE `orders` (`id` int)"

    hvrhiveagent.drop_and_recreate(spec)

    calls = opts.connections.hive.cursor.execute.call_args_list
    assert any('DROP TABLE IF EXISTS' in str(c) and 'orders' in str(c) for c in calls)
    assert any("CREATE TABLE `orders`" in str(c) for c in calls)


def test_drop_and_recreate_uses_configured_database(monkeypatch):
    opts = make_options()
    opts.connections.hive.database = 'testdb'
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    spec = make_tablespec('orders', 'orders__x', {'id': 'int'})
    spec.create_stmt = "CREATE EXTERNAL TABLE `orders__x` (`id` int)"

    hvrhiveagent.drop_and_recreate(spec)

    calls = opts.connections.hive.cursor.execute.call_args_list
    assert any('testdb' in str(c) for c in calls)
