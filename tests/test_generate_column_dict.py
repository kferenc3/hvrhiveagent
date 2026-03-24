"""
Tests for hvrhiveagent.generate_column_dict.

generate_column_dict calls the HVR API to retrieve column definitions for a
table, maps each source type to a Hive type via convert_datatypes, and then
appends metadata columns depending on the internal/burst flags.

All calls to options.connections.hvr6 are mocked so that tests stay fast and
fully isolated from the network.
"""
import pytest
from unittest.mock import MagicMock, patch
import hvrhiveagent
from conftest import make_options


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_col(data_type, *, charlen=None, nullable=True, key=False, distrib_key=False):
    """Build a single column entry as returned by the HVR API."""
    attrs = {'nullable': nullable}
    if charlen is not None:
        attrs['charlen'] = charlen
    col = {'data_type': data_type, 'attributes': attrs}
    if key:
        col['key'] = True
    if distrib_key:
        col['distrib_key'] = True
    return col


def _setup(monkeypatch, opts, api_resp=None):
    """Attach opts to the module and wire up a mock API response."""
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    if api_resp is not None:
        opts.connections.hvr6.get.return_value = api_resp


def _simple_resp():
    """A minimal two-column API response with no keys or distrib markers."""
    return {
        'id':   _make_col('int'),
        'name': _make_col('varchar', charlen=100),
    }


# ---------------------------------------------------------------------------
# Basic column mapping
# ---------------------------------------------------------------------------

class TestBasicColumnMapping:
    def test_returns_tuple(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        result = hvrhiveagent.generate_column_dict(tbl_name='orders')
        assert isinstance(result, tuple) and len(result) == 2

    def test_column_types_are_converted(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders')
        assert col_dict['id'] == 'int'
        assert col_dict['name'] == 'varchar(100)'

    def test_all_api_columns_present(self, monkeypatch):
        opts = make_options()
        resp = {'a': _make_col('int'), 'b': _make_col('bigint'), 'c': _make_col('varchar')}
        _setup(monkeypatch, opts, resp)
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders')
        assert set(col_dict.keys()) >= {'a', 'b', 'c'}

    def test_primary_keys_empty_when_no_key_marker(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        _, primary_keys = hvrhiveagent.generate_column_dict(tbl_name='orders')
        assert primary_keys == []


# ---------------------------------------------------------------------------
# External table (internal=False, burst=False)
# ---------------------------------------------------------------------------

class TestExternalTable:
    def test_hvr_change_op_added(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=False, burst=False)
        assert col_dict.get('hvr_change_op') == 'int'

    def test_hvr_change_sequence_added(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=False, burst=False)
        assert col_dict.get('hvr_change_sequence') == 'varchar(45)'

    def test_hvr_change_time_is_varchar50(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=False, burst=False)
        assert col_dict.get('hvr_change_time') == 'varchar(50)'

    def test_no_isdeleted_or_integ_tstamp(self, monkeypatch):
        opts = make_options()
        opts.isdeleted = 'is_deleted'
        opts.integ_tstamp = 'integ_tstamp'
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=False, burst=False)
        assert 'is_deleted' not in col_dict
        assert 'integ_tstamp' not in col_dict

    def test_no_not_null_suffix(self, monkeypatch):
        opts = make_options()
        resp = {'id': _make_col('int', nullable=False)}
        _setup(monkeypatch, opts, resp)
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=False, burst=False)
        assert 'NOT NULL' not in col_dict['id']


# ---------------------------------------------------------------------------
# Internal non-burst table (internal=True, burst=False)
# ---------------------------------------------------------------------------

class TestInternalTable:
    def test_not_null_appended_for_non_nullable_non_key_column(self, monkeypatch):
        opts = make_options()
        resp = {'id': _make_col('int', nullable=False)}
        _setup(monkeypatch, opts, resp)
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert col_dict['id'] == 'int NOT NULL'

    def test_not_null_not_appended_for_nullable_column(self, monkeypatch):
        opts = make_options()
        resp = {'id': _make_col('int', nullable=True)}
        _setup(monkeypatch, opts, resp)
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert 'NOT NULL' not in col_dict['id']

    def test_not_null_not_appended_for_key_column(self, monkeypatch):
        """Key columns must not get NOT NULL even if non-nullable."""
        opts = make_options()
        resp = {'id': _make_col('int', nullable=False, key=True)}
        _setup(monkeypatch, opts, resp)
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert col_dict['id'] == 'int'

    def test_primary_keys_collected(self, monkeypatch):
        opts = make_options()
        resp = {
            'id':   _make_col('int', key=True),
            'name': _make_col('varchar'),
        }
        _setup(monkeypatch, opts, resp)
        _, primary_keys = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert primary_keys == ['id']

    def test_multiple_primary_keys(self, monkeypatch):
        opts = make_options()
        resp = {
            'tenant_id': _make_col('int', key=True),
            'order_id':  _make_col('int', key=True),
            'name':      _make_col('varchar'),
        }
        _setup(monkeypatch, opts, resp)
        _, primary_keys = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert set(primary_keys) == {'tenant_id', 'order_id'}

    def test_isdeleted_column_added_when_configured(self, monkeypatch):
        opts = make_options()
        opts.isdeleted = 'is_deleted'
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert col_dict.get('is_deleted') == 'smallint'

    def test_isdeleted_not_added_when_empty(self, monkeypatch):
        opts = make_options()
        opts.isdeleted = ''
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert 'is_deleted' not in col_dict

    def test_integ_tstamp_added_when_configured(self, monkeypatch):
        opts = make_options()
        opts.integ_tstamp = 'integ_tstamp'
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert col_dict.get('integ_tstamp') == 'timestamp'

    def test_integ_tstamp_not_added_when_empty(self, monkeypatch):
        opts = make_options()
        opts.integ_tstamp = ''
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert 'integ_tstamp' not in col_dict

    def test_no_hvr_change_columns(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert 'hvr_change_op' not in col_dict
        assert 'hvr_change_sequence' not in col_dict
        assert 'hvr_change_time' not in col_dict


# ---------------------------------------------------------------------------
# Internal burst table (internal=True, burst=True)
# ---------------------------------------------------------------------------

class TestInternalBurstTable:
    def test_hvr_change_time_is_timestamp(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=True)
        assert col_dict.get('hvr_change_time') == 'timestamp'

    def test_hvr_change_op_added(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=True)
        assert col_dict.get('hvr_change_op') == 'int'

    def test_hvr_change_sequence_added(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=True)
        assert col_dict.get('hvr_change_sequence') == 'varchar(45)'

    def test_isdeleted_not_added(self, monkeypatch):
        opts = make_options()
        opts.isdeleted = 'is_deleted'
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=True)
        assert 'is_deleted' not in col_dict

    def test_integ_tstamp_not_added(self, monkeypatch):
        opts = make_options()
        opts.integ_tstamp = 'integ_tstamp'
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=True)
        assert 'integ_tstamp' not in col_dict


# ---------------------------------------------------------------------------
# External burst table (internal=False, burst=True)
# ---------------------------------------------------------------------------

class TestExternalBurstTable:
    def test_hvr_change_time_is_varchar50(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=False, burst=True)
        assert col_dict.get('hvr_change_time') == 'varchar(50)'

    def test_hvr_change_op_added(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, _simple_resp())
        col_dict, _ = hvrhiveagent.generate_column_dict(tbl_name='orders', internal=False, burst=True)
        assert col_dict.get('hvr_change_op') == 'int'


# ---------------------------------------------------------------------------
# Distribution key handling
# ---------------------------------------------------------------------------

class TestDistributionKeys:
    def test_dist_key_from_api_response(self, monkeypatch):
        opts = make_options()
        opts.distribution_keys = ''
        resp = {
            'id':   _make_col('int', distrib_key=True),
            'name': _make_col('varchar'),
        }
        _setup(monkeypatch, opts, resp)
        hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert 'orders:id' in opts.distribution_keys

    def test_dist_key_from_variable_takes_precedence(self, monkeypatch):
        """When distribution_keys is pre-configured for the table, API markers are ignored."""
        opts = make_options()
        opts.distribution_keys = 'orders:name'
        resp = {
            'id':   _make_col('int', distrib_key=True),
            'name': _make_col('varchar'),
        }
        _setup(monkeypatch, opts, resp)
        hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        # options.distribution_keys must not be mutated when the table already had an entry
        assert opts.distribution_keys == 'orders:name'

    def test_dist_key_for_other_table_does_not_block_api_discovery(self, monkeypatch):
        """A dist key entry for a different table should not suppress API discovery for this table."""
        opts = make_options()
        opts.distribution_keys = 'other_table:id'
        resp = {
            'id':   _make_col('int', distrib_key=True),
            'name': _make_col('varchar'),
        }
        _setup(monkeypatch, opts, resp)
        hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert 'orders:id' in opts.distribution_keys

    def test_no_dist_key_mutation_when_none_found(self, monkeypatch):
        opts = make_options()
        opts.distribution_keys = ''
        _setup(monkeypatch, opts, _simple_resp())
        hvrhiveagent.generate_column_dict(tbl_name='orders', internal=True, burst=False)
        assert opts.distribution_keys == ''

    def test_dist_key_not_discovered_for_external_table(self, monkeypatch):
        """distrib_key markers in the API response are only checked when internal=True."""
        opts = make_options()
        opts.distribution_keys = ''
        resp = {'id': _make_col('int', distrib_key=True)}
        _setup(monkeypatch, opts, resp)
        hvrhiveagent.generate_column_dict(tbl_name='orders', internal=False, burst=False)
        assert opts.distribution_keys == ''
