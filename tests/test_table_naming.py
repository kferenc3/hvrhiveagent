"""
Tests for hvrhiveagent.generate_table_name and hvrhiveagent.has_default_partition.
"""
import hvrhiveagent
from conftest import make_options


# ---------------------------------------------------------------------------
# generate_table_name
# ---------------------------------------------------------------------------

def test_generate_table_name_external(monkeypatch):
    monkeypatch.setattr(hvrhiveagent, 'options', make_options(), raising=False)
    assert hvrhiveagent.generate_table_name('orders', burst=False, internal=False) == "orders__x"


def test_generate_table_name_internal(monkeypatch):
    monkeypatch.setattr(hvrhiveagent, 'options', make_options(), raising=False)
    assert hvrhiveagent.generate_table_name('orders', burst=False, internal=True) == "orders"


def test_generate_table_name_burst_external(monkeypatch):
    monkeypatch.setattr(hvrhiveagent, 'options', make_options(), raising=False)
    assert hvrhiveagent.generate_table_name('orders', burst=True, internal=False) == "orders__bx"


def test_generate_table_name_burst_internal(monkeypatch):
    monkeypatch.setattr(hvrhiveagent, 'options', make_options(), raising=False)
    assert hvrhiveagent.generate_table_name('orders', burst=True, internal=True) == "orders__b"


def test_generate_table_name_with_base_name_alias(monkeypatch):
    opts = make_options(tables=['orders'], table_base_names=['schema_orders'])
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent.generate_table_name('orders', burst=False, internal=False) == "schema_orders__x"
    assert hvrhiveagent.generate_table_name('orders', burst=False, internal=True) == "schema_orders"


# ---------------------------------------------------------------------------
# has_default_partition
# ---------------------------------------------------------------------------

def test_has_default_partition_false_no_keys(monkeypatch):
    opts = make_options()
    opts.default_partition = False
    opts.partition_keys = ''
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent.has_default_partition('orders') is False


def test_has_default_partition_true_no_keys(monkeypatch):
    opts = make_options()
    opts.default_partition = True
    opts.partition_keys = ''
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent.has_default_partition('orders') is True


def test_has_default_partition_suppressed_by_override_for_table(monkeypatch):
    opts = make_options()
    opts.default_partition = True
    opts.partition_keys = 'orders:region'
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent.has_default_partition('orders') is False


def test_has_default_partition_override_for_different_table_does_not_affect(monkeypatch):
    opts = make_options()
    opts.default_partition = True
    opts.partition_keys = 'customers:region'
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent.has_default_partition('orders') is True
