"""
Tests for hvrhiveagent.create_table.

create_table builds a Tablespec (including the DDL CREATE statement) based on
table type (internal/external), burst flag, partition keys, and distribution keys.

All calls to generate_column_dict and _ideal_bucket_count are mocked so that
tests stay fast and fully isolated.
"""
import pytest
from unittest.mock import patch, MagicMock
import hvrhiveagent
from conftest import make_options


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _mock_col_resp(cols=None, primary_keys=None):
    """Return a (col_dict, primary_keys) tuple as generate_column_dict would."""
    col_dict = cols if cols is not None else {'id': 'int', 'name': 'varchar(255)'}
    pks = primary_keys if primary_keys is not None else ['id']
    return col_dict, pks


def _setup(monkeypatch, opts, col_dict=None, primary_keys=None, bucket_count=1,
           serde='\'field.delim\'=\',\'', tbl_props='\'skip.header.line.count\' = \'1\''):
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    monkeypatch.setattr(
        hvrhiveagent, 'generate_column_dict',
        lambda **kwargs: _mock_col_resp(col_dict, primary_keys),
        raising=False,
    )
    monkeypatch.setattr(
        hvrhiveagent, '_ideal_bucket_count',
        lambda tbl: bucket_count,
        raising=False,
    )
    monkeypatch.setattr(
        hvrhiveagent, 'get_csv_format',
        lambda: (serde, tbl_props),
        raising=False,
    )


# ---------------------------------------------------------------------------
# External table (not internal, not burst)
# ---------------------------------------------------------------------------

class TestExternalTable:
    def test_returns_tablespec(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=False)
        assert isinstance(result, hvrhiveagent.Tablespec)

    def test_tbl_name_has_x_suffix(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=False)
        assert result.tbl_name == 'orders__x'

    def test_create_stmt_is_external(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=False)
        assert 'CREATE EXTERNAL TABLE' in result.create_stmt

    def test_create_stmt_textfile_format(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=False)
        assert 'STORED AS TEXTFILE' in result.create_stmt

    def test_create_stmt_contains_location(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=False)
        assert "LOCATION" in result.create_stmt
        assert 'orders' in result.create_stmt

    def test_create_stmt_contains_serde(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=False)
        assert 'LazySimpleSerDe' in result.create_stmt

    def test_col_dict_populated(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, col_dict={'id': 'int', 'name': 'varchar(255)'})
        result = hvrhiveagent.create_table('orders', burst=False, internal=False)
        assert result.col_dict == {'id': 'int', 'name': 'varchar(255)'}

    def test_columns_appear_in_stmt(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, col_dict={'id': 'int', 'name': 'varchar(255)'})
        result = hvrhiveagent.create_table('orders', burst=False, internal=False)
        assert '`id` int' in result.create_stmt
        assert '`name` varchar(255)' in result.create_stmt

    def test_no_orc_or_clustered_by(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=False)
        assert 'STORED AS ORC' not in result.create_stmt
        assert 'CLUSTERED BY' not in result.create_stmt


# ---------------------------------------------------------------------------
# Internal non-burst table
# ---------------------------------------------------------------------------

class TestInternalTable:
    def test_tbl_name_no_suffix(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert result.tbl_name == 'orders'

    def test_create_stmt_not_external(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'EXTERNAL' not in result.create_stmt

    def test_create_stmt_orc_transactional(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'STORED AS ORC' in result.create_stmt
        assert "'transactional'='true'" in result.create_stmt

    def test_clustered_by_primary_key(self, monkeypatch):
        opts = make_options()
        opts.distribution_keys = ''
        _setup(monkeypatch, opts, primary_keys=['id'])
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'CLUSTERED BY (`id`)' in result.create_stmt

    def test_clustered_by_distribution_keys(self, monkeypatch):
        opts = make_options()
        opts.distribution_keys = 'orders:id,name'
        _setup(monkeypatch, opts, primary_keys=['id'])
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert '`id`' in result.create_stmt
        assert '`name`' in result.create_stmt

    def test_clustered_by_first_col_when_no_keys(self, monkeypatch):
        opts = make_options()
        opts.distribution_keys = ''
        _setup(monkeypatch, opts, col_dict={'col_a': 'int', 'col_b': 'varchar(10)'}, primary_keys=[])
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'CLUSTERED BY (`col_a`)' in result.create_stmt

    def test_bucket_count_used(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, bucket_count=8)
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'INTO 8 BUCKETS' in result.create_stmt

    def test_primary_key_constraint_in_stmt(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, primary_keys=['id'])
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'CONSTRAINT pk_orders PRIMARY KEY (`id`) DISABLE NOVALIDATE' in result.create_stmt

    def test_no_partition_when_not_configured(self, monkeypatch):
        opts = make_options()
        opts.partition_keys = ''
        opts.default_partition = False
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'PARTITIONED BY' not in result.create_stmt

    def test_default_partition_added(self, monkeypatch):
        opts = make_options()
        opts.partition_keys = ''
        opts.default_partition = True
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'PARTITIONED BY (`partition_date` DATE)' in result.create_stmt

    def test_manual_partition_key(self, monkeypatch):
        opts = make_options()
        opts.partition_keys = 'orders:region'
        opts.default_partition = False
        _setup(monkeypatch, opts, col_dict={'id': 'int', 'region': 'varchar(50)'}, primary_keys=['id'])
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'PARTITIONED BY (`region` varchar(50))' in result.create_stmt

    def test_manual_partition_key_removed_from_columns(self, monkeypatch):
        opts = make_options()
        opts.partition_keys = 'orders:region'
        opts.default_partition = False
        _setup(monkeypatch, opts, col_dict={'id': 'int', 'region': 'varchar(50)'}, primary_keys=['id'])
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        # 'region' should not appear in the main column list (only in PARTITIONED BY)
        col_section = result.create_stmt.split(')')[0]
        assert '`region`' not in col_section

    def test_missing_partition_key_skipped_with_warning(self, monkeypatch, caplog):
        import logging
        opts = make_options()
        opts.partition_keys = 'orders:nonexistent'
        opts.default_partition = False
        _setup(monkeypatch, opts, col_dict={'id': 'int'}, primary_keys=['id'])
        with caplog.at_level(logging.WARNING, logger='hvrhiveagent'):
            result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'nonexistent' in caplog.text
        assert 'PARTITIONED BY' not in result.create_stmt

    def test_partition_key_for_different_table_ignored(self, monkeypatch):
        opts = make_options()
        opts.partition_keys = 'other_table:region'
        opts.default_partition = False
        _setup(monkeypatch, opts, col_dict={'id': 'int', 'region': 'varchar(50)'}, primary_keys=['id'])
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'PARTITIONED BY' not in result.create_stmt

    def test_default_partition_overridden_by_manual_key(self, monkeypatch):
        """When a manual partition key is set for the table, default_partition is ignored."""
        opts = make_options()
        opts.partition_keys = 'orders:region'
        opts.default_partition = True
        _setup(monkeypatch, opts, col_dict={'id': 'int', 'region': 'varchar(50)'}, primary_keys=['id'])
        result = hvrhiveagent.create_table('orders', burst=False, internal=True)
        assert 'partition_date' not in result.create_stmt
        assert 'PARTITIONED BY (`region`' in result.create_stmt


# ---------------------------------------------------------------------------
# Internal burst table
# ---------------------------------------------------------------------------

class TestBurstTable:
    def test_tbl_name_has_b_suffix(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=True, internal=True)
        assert result.tbl_name == 'orders__b'

    def test_burst_always_one_bucket(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, bucket_count=32)
        result = hvrhiveagent.create_table('orders', burst=True, internal=True)
        assert 'INTO 1 BUCKETS' in result.create_stmt

    def test_ideal_bucket_count_not_called_for_burst(self, monkeypatch):
        opts = make_options()
        monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
        monkeypatch.setattr(
            hvrhiveagent, 'generate_column_dict',
            lambda **kwargs: _mock_col_resp(),
            raising=False,
        )
        called = []
        monkeypatch.setattr(
            hvrhiveagent, '_ideal_bucket_count',
            lambda tbl: called.append(tbl) or 16,
            raising=False,
        )
        hvrhiveagent.create_table('orders', burst=True, internal=True)
        assert called == [], "_ideal_bucket_count should not be called for burst tables"

    def test_orc_transactional(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=True, internal=True)
        assert 'STORED AS ORC' in result.create_stmt
        assert "'transactional'='true'" in result.create_stmt


# ---------------------------------------------------------------------------
# External burst table (__bx)
# ---------------------------------------------------------------------------

class TestExternalBurstTable:
    def test_tbl_name_has_bx_suffix(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=True, internal=False)
        assert result.tbl_name == 'orders__bx'

    def test_create_stmt_is_external(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=True, internal=False)
        assert 'CREATE EXTERNAL TABLE' in result.create_stmt

    def test_create_stmt_textfile_format(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('orders', burst=True, internal=False)
        assert 'STORED AS TEXTFILE' in result.create_stmt


# ---------------------------------------------------------------------------
# Base name remapping
# ---------------------------------------------------------------------------

class TestBaseNameRemapping:
    def test_base_name_used_in_tbl_name(self, monkeypatch):
        opts = make_options(tables=['schema.orders'], table_base_names=['orders'])
        opts.table_keys = {'schema.orders': ['id']}
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('schema.orders', burst=False, internal=True)
        assert result.tbl_name == 'orders'

    def test_base_name_with_suffix(self, monkeypatch):
        opts = make_options(tables=['schema.orders'], table_base_names=['orders'])
        opts.table_keys = {'schema.orders': ['id']}
        _setup(monkeypatch, opts)
        result = hvrhiveagent.create_table('schema.orders', burst=False, internal=False)
        assert result.tbl_name == 'orders__x'
