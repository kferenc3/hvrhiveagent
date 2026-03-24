"""
Tests for hvrhiveagent.process_table — the main per-table orchestration.

process_table creates the four table variants (ext, ext-burst, int, int-burst),
manages schema state via compare_definition / drop_and_recreate, loads data,
and for integrate cycles runs the MERGE before archiving.

All collaborators (create_table, compare_definition, drop_and_recreate,
table_exists, merge_data, insert_data, archive_files) are mocked so that
tests are fast and fully isolated.
"""
import pytest
from unittest.mock import MagicMock, call
import hvrhiveagent
from conftest import make_options, make_tablespec


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_specs(tbl='orders'):
    """Return the four Tablespec objects in the order create_table is called."""
    tbl_ext       = make_tablespec(tbl, f'{tbl}__x',  {'id': 'int', 'name': 'varchar(255)'}, internal=False, burst=False)
    tbl_ext_burst = make_tablespec(tbl, f'{tbl}__bx', {'id': 'int', 'hvr_change_op': 'int'}, internal=False, burst=True)
    tbl_int       = make_tablespec(tbl, tbl,           {'id': 'int', 'name': 'varchar(255)'}, internal=True,  burst=False)
    tbl_int_burst = make_tablespec(tbl, f'{tbl}__b',  {'id': 'int', 'hvr_change_op': 'int'}, internal=True,  burst=True)
    tbl_ext.create_stmt       = f'CREATE EXTERNAL TABLE `{tbl}__x` ...'
    tbl_ext_burst.create_stmt = f'CREATE EXTERNAL TABLE `{tbl}__bx` ...'
    tbl_int.create_stmt       = f'CREATE TABLE `{tbl}` ...'
    tbl_int_burst.create_stmt = f'CREATE TABLE `{tbl}__b` ...'
    return tbl_ext, tbl_ext_burst, tbl_int, tbl_int_burst


def _setup(monkeypatch, opts, specs=None, compare_results=None, tbl_exists=True):
    """Wire up module-level options and mock all collaborators."""
    tbl_ext, tbl_ext_burst, tbl_int, tbl_int_burst = specs or _make_specs()
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    # create_table is called four times in a fixed order
    monkeypatch.setattr(
        hvrhiveagent, 'create_table',
        MagicMock(side_effect=[tbl_ext, tbl_ext_burst, tbl_int, tbl_int_burst]),
        raising=False,
    )

    if compare_results is not None:
        monkeypatch.setattr(
            hvrhiveagent, 'compare_definition',
            MagicMock(side_effect=compare_results),
            raising=False,
        )
    else:
        monkeypatch.setattr(hvrhiveagent, 'compare_definition', MagicMock(return_value=0), raising=False)

    monkeypatch.setattr(hvrhiveagent, 'drop_and_recreate', MagicMock(), raising=False)
    monkeypatch.setattr(hvrhiveagent, 'table_exists', MagicMock(return_value=tbl_exists), raising=False)
    monkeypatch.setattr(hvrhiveagent, 'merge_data', MagicMock(), raising=False)
    monkeypatch.setattr(hvrhiveagent, 'archive_files', MagicMock(), raising=False)
    monkeypatch.setattr(hvrhiveagent, 'insert_data', MagicMock(return_value='INSERT INTO ...'), raising=False)

    return {
        'tbl_ext': tbl_ext, 'tbl_ext_burst': tbl_ext_burst,
        'tbl_int': tbl_int, 'tbl_int_burst': tbl_int_burst,
    }


# ---------------------------------------------------------------------------
# Refresh + recreate=True  (drop-and-recreate all four tables)
# ---------------------------------------------------------------------------

class TestRefreshRecreate:
    def test_drop_and_recreate_called_for_all_four_tables(self, monkeypatch):
        opts = make_options()
        specs = _make_specs()
        _setup(monkeypatch, opts, specs=specs)

        hvrhiveagent.process_table('orders', refr=True, recreate=True)

        drop_recreate = hvrhiveagent.drop_and_recreate
        assert drop_recreate.call_count == 4
        called_specs = [c.args[0] for c in drop_recreate.call_args_list]
        assert set(s.tbl_name for s in called_specs) == {
            'orders__x', 'orders__bx', 'orders', 'orders__b'
        }

    def test_compare_definition_not_called_when_recreate(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        hvrhiveagent.process_table('orders', refr=True, recreate=True)
        assert hvrhiveagent.compare_definition.call_count == 0

    def test_int_table_not_truncated_when_recreated(self, monkeypatch):
        """When recreate=True the int table is dropped/recreated, so no separate TRUNCATE."""
        opts = make_options()
        _setup(monkeypatch, opts)
        hvrhiveagent.process_table('orders', refr=True, recreate=True)

        exec_calls = [str(c) for c in opts.connections.hive.cursor.execute.call_args_list]
        # No standalone TRUNCATE of the main int table; cursor.execute is only called for INSERT
        truncate_int = [c for c in exec_calls if 'TRUNCATE' in c and 'orders' in c and '__b' not in c]
        assert truncate_int == []

    def test_insert_from_ext_to_int(self, monkeypatch):
        opts = make_options()
        m = _setup(monkeypatch, opts)
        hvrhiveagent.process_table('orders', refr=True, recreate=True)

        insert_data = hvrhiveagent.insert_data
        assert insert_data.call_count == 1
        src_spec, tgt_spec = insert_data.call_args.args
        assert src_spec.tbl_name == 'orders__x'
        assert tgt_spec.tbl_name == 'orders'

    def test_merge_not_called_on_refresh(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        hvrhiveagent.process_table('orders', refr=True, recreate=True)
        assert hvrhiveagent.merge_data.call_count == 0

    def test_archive_files_called(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        hvrhiveagent.process_table('orders', refr=True, recreate=True)
        hvrhiveagent.archive_files.assert_called_once_with('orders')


# ---------------------------------------------------------------------------
# Refresh + recreate=False  (compare_definition-driven schema management)
# ---------------------------------------------------------------------------

class TestRefreshCompare:
    def test_compare_definition_called_for_all_four_tables(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0, 0, 0])
        hvrhiveagent.process_table('orders', refr=True, recreate=False)
        assert hvrhiveagent.compare_definition.call_count == 4

    def test_compare_result_1_creates_table(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[1, 0, 0, 0])
        hvrhiveagent.process_table('orders', refr=True, recreate=False)

        exec_calls = [str(c) for c in opts.connections.hive.cursor.execute.call_args_list]
        assert any('CREATE EXTERNAL TABLE' in c and 'orders__x' in c for c in exec_calls)

    def test_compare_result_2_drops_and_recreates(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[2, 0, 0, 0])
        hvrhiveagent.process_table('orders', refr=True, recreate=False)
        assert hvrhiveagent.drop_and_recreate.call_count == 1

    def test_compare_result_0_skips_table(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0, 0, 0])
        hvrhiveagent.process_table('orders', refr=True, recreate=False)
        assert hvrhiveagent.drop_and_recreate.call_count == 0

    def test_insert_from_ext_to_int_on_refresh(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        hvrhiveagent.process_table('orders', refr=True, recreate=False)

        insert_data = hvrhiveagent.insert_data
        src_spec, tgt_spec = insert_data.call_args.args
        assert src_spec.tbl_name == 'orders__x'
        assert tgt_spec.tbl_name == 'orders'

    def test_merge_not_called_on_refresh(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        hvrhiveagent.process_table('orders', refr=True, recreate=False)
        assert hvrhiveagent.merge_data.call_count == 0

    def test_int_table_truncated_before_insert(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        hvrhiveagent.process_table('orders', refr=True, recreate=False)

        exec_calls = [str(c) for c in opts.connections.hive.cursor.execute.call_args_list]
        assert any('TRUNCATE' in c and 'orders' in c and '__b' not in c for c in exec_calls)

    def test_archive_files_called(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts)
        hvrhiveagent.process_table('orders', refr=True, recreate=False)
        hvrhiveagent.archive_files.assert_called_once_with('orders')


# ---------------------------------------------------------------------------
# Integrate (refr=False)
# ---------------------------------------------------------------------------

class TestIntegrate:
    def test_compare_definition_called_only_for_burst_tables(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0])
        hvrhiveagent.process_table('orders', refr=False)
        # Only __bx and __b are checked on integrate
        assert hvrhiveagent.compare_definition.call_count == 2
        checked = [c.args[0].tbl_name for c in hvrhiveagent.compare_definition.call_args_list]
        assert set(checked) == {'orders__bx', 'orders__b'}

    def test_int_burst_table_truncated_before_insert(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0])
        hvrhiveagent.process_table('orders', refr=False)

        exec_calls = [str(c) for c in opts.connections.hive.cursor.execute.call_args_list]
        assert any('TRUNCATE' in c and 'orders__b' in c for c in exec_calls)

    def test_insert_from_ext_burst_to_int_burst(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0])
        hvrhiveagent.process_table('orders', refr=False)

        insert_data = hvrhiveagent.insert_data
        src_spec, tgt_spec = insert_data.call_args.args
        assert src_spec.tbl_name == 'orders__bx'
        assert tgt_spec.tbl_name == 'orders__b'

    def test_merge_called_with_burst_and_int(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0])
        hvrhiveagent.process_table('orders', refr=False)

        merge_data = hvrhiveagent.merge_data
        assert merge_data.call_count == 1
        src_spec, tgt_spec = merge_data.call_args.args
        assert src_spec.tbl_name == 'orders__b'
        assert tgt_spec.tbl_name == 'orders'

    def test_missing_int_table_raises_before_merge(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0], tbl_exists=False)
        with pytest.raises(ValueError, match="doesn't exist"):
            hvrhiveagent.process_table('orders', refr=False)

    def test_merge_not_called_when_int_table_missing(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0], tbl_exists=False)
        try:
            hvrhiveagent.process_table('orders', refr=False)
        except ValueError:
            pass
        assert hvrhiveagent.merge_data.call_count == 0

    def test_archive_files_called(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0])
        hvrhiveagent.process_table('orders', refr=False)
        hvrhiveagent.archive_files.assert_called_once_with('orders')

    def test_burst_table_created_when_compare_returns_1(self, monkeypatch):
        opts = make_options()
        specs = _make_specs()
        _setup(monkeypatch, opts, specs=specs, compare_results=[1, 0])
        hvrhiveagent.process_table('orders', refr=False)

        exec_calls = [str(c) for c in opts.connections.hive.cursor.execute.call_args_list]
        assert any('CREATE EXTERNAL TABLE' in c and 'orders__bx' in c for c in exec_calls)

    def test_burst_table_dropped_and_recreated_when_compare_returns_2(self, monkeypatch):
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[2, 0])
        hvrhiveagent.process_table('orders', refr=False)
        assert hvrhiveagent.drop_and_recreate.call_count == 1

    def test_int_table_not_truncated_on_integrate(self, monkeypatch):
        """On integrate the main int table is NOT truncated (only int_burst is)."""
        opts = make_options()
        _setup(monkeypatch, opts, compare_results=[0, 0])
        hvrhiveagent.process_table('orders', refr=False)

        exec_calls = [str(c) for c in opts.connections.hive.cursor.execute.call_args_list]
        # TRUNCATE of 'orders' (without __b suffix) must NOT appear before merge
        truncate_orders = [c for c in exec_calls if 'TRUNCATE' in c and 'orders' in c and '__b' not in c]
        assert truncate_orders == []
