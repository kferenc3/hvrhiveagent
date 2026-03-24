"""
Tests for hvrhiveagent.process_args — CLI argument and environment variable parsing.
"""
import pytest
import hvrhiveagent
from conftest import base_env, mock_clients


def test_too_few_args_raises():
    with pytest.raises(ValueError, match="Not enough arguments"):
        hvrhiveagent.process_args(['script.py', 'mode', 'chn'])


def test_no_tables_returns_none(monkeypatch):
    base_env(monkeypatch, tables='')
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc'])
    assert result is None


def test_r_flag_sets_recreate_on_refresh(monkeypatch):
    base_env(monkeypatch)
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc', '-r'])
    assert result.recreate_tables_on_refresh is True


def test_p_flag_sets_default_partition(monkeypatch):
    base_env(monkeypatch)
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc', '-p'])
    assert result.default_partition is True


def test_d_flag_without_value_uses_default_column(monkeypatch):
    base_env(monkeypatch)
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc', '-d'])
    assert result.isdeleted == 'hvr_is_deleted'


def test_d_flag_with_custom_column(monkeypatch):
    base_env(monkeypatch)
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(
        ['script.py', 'integ_end', 'mychannel', 'myloc', '-d', 'my_deleted_col']
    )
    assert result.isdeleted == 'my_deleted_col'


def test_t_flag_without_value_uses_default_column(monkeypatch):
    base_env(monkeypatch)
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc', '-t'])
    assert result.integ_tstamp == 'hvr_change_time'


def test_t_flag_with_custom_column(monkeypatch):
    base_env(monkeypatch)
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(
        ['script.py', 'integ_end', 'mychannel', 'myloc', '-t', 'my_ts_col']
    )
    assert result.integ_tstamp == 'my_ts_col'


def test_verifyssl_0_disables_verification(monkeypatch):
    base_env(monkeypatch, extra={'HVR_HIVEAGENT_VERIFYSSL': '0'})
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc'])
    assert result.verify_ssl is False


def test_verifyssl_1_enables_verification(monkeypatch):
    base_env(monkeypatch, extra={'HVR_HIVEAGENT_VERIFYSSL': '1'})
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc'])
    assert result.verify_ssl is True


def test_verifyssl_cert_path_used_as_ca_bundle(monkeypatch):
    base_env(monkeypatch, extra={'HVR_HIVEAGENT_VERIFYSSL': '/etc/ssl/certs/ca-bundle.crt'})
    mock_clients(monkeypatch)
    result = hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc'])
    assert result.verify_ssl == '/etc/ssl/certs/ca-bundle.crt'


def test_missing_hvr_connect_string_raises(monkeypatch):
    base_env(monkeypatch)
    monkeypatch.setenv('HVR_HIVEAGENT_HVRCONNECT', '')
    mock_clients(monkeypatch)
    with pytest.raises(Exception, match="No HVR connection string"):
        hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc'])


def test_missing_hive_connect_string_raises(monkeypatch):
    base_env(monkeypatch)
    monkeypatch.setenv('HVR_HIVEAGENT_HIVECONNECT', '')
    mock_clients(monkeypatch)
    with pytest.raises(Exception, match="No Hive connection string"):
        hvrhiveagent.process_args(['script.py', 'integ_end', 'mychannel', 'myloc'])
