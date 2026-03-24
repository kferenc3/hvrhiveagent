"""
Tests for HDFS file archiving:
  - hvrhiveagent.archive_stale_files
  - hvrhiveagent.archive_files
"""
import pytest
import hvrhiveagent
import pyarrow.fs as fs
from unittest.mock import MagicMock
from conftest import make_options


def _file_info(path, file_type=fs.FileType.File):
    info = MagicMock()
    info.type = file_type
    info.path = path
    return info


# ---------------------------------------------------------------------------
# archive_stale_files
# ---------------------------------------------------------------------------

def test_archive_stale_files_empty_staging_hvr_raises(monkeypatch):
    opts = make_options()
    opts.staging_hvr = ''
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    with pytest.raises(ValueError, match="options.staging_hvr must be set"):
        hvrhiveagent.archive_stale_files()


def test_archive_stale_files_invalid_scheme_raises(monkeypatch):
    opts = make_options()
    opts.staging_hvr = 'file:///local/path'
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    with pytest.raises(ValueError, match="Invalid staging HVR path"):
        hvrhiveagent.archive_stale_files()


def test_archive_stale_files_no_stale_files_does_not_move(monkeypatch):
    opts = make_options()
    opts.staging_hvr = 'hdfs://namenode:8020/staging/hvr'
    opts.files = ['/staging/hvr/orders/data.csv']

    opts.connections.hdfs.connection.get_file_info.return_value = [
        _file_info('/staging/hvr/orders/data.csv')
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    hvrhiveagent.archive_stale_files()

    opts.connections.hdfs.connection.move.assert_not_called()


def test_archive_stale_files_stale_csv_moved_to_archive(monkeypatch):
    opts = make_options()
    opts.staging_hvr = 'hdfs://namenode:8020/staging/hvr'
    opts.files = ['/staging/hvr/orders/known.csv']

    opts.connections.hdfs.connection.get_file_info.return_value = [
        _file_info('/staging/hvr/orders/stale.csv'),
        _file_info('/staging/hvr/orders/known.csv'),
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    hvrhiveagent.archive_stale_files()

    opts.connections.hdfs.connection.create_dir.assert_called()
    opts.connections.hdfs.connection.move.assert_called_once()
    move_call = opts.connections.hdfs.connection.move.call_args
    assert 'stale.csv' in str(move_call)
    assert '_hvr_archive' in str(move_call)


# ---------------------------------------------------------------------------
# archive_files
# ---------------------------------------------------------------------------

def test_archive_files_empty_staging_hvr_raises(monkeypatch):
    opts = make_options()
    opts.staging_hvr = ''
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    with pytest.raises(ValueError, match="options.staging_hvr must be set"):
        hvrhiveagent.archive_files('orders')


def test_archive_files_empty_files_list_does_not_move(monkeypatch):
    opts = make_options()
    opts.staging_hvr = 'hdfs://namenode:8020/staging/hvr'
    opts.files = []
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    hvrhiveagent.archive_files('orders')
    opts.connections.hdfs.connection.move.assert_not_called()


def test_archive_files_matching_file_is_moved(monkeypatch):
    opts = make_options()
    opts.staging_hvr = 'hdfs://namenode:8020/staging/hvr'
    opts.files = ['/staging/hvr/orders/orders_001.csv']

    mock_info = MagicMock()
    mock_info.type = fs.FileType.File
    opts.connections.hdfs.connection.get_file_info.return_value = mock_info
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    hvrhiveagent.archive_files('orders')

    opts.connections.hdfs.connection.move.assert_called_once()


def test_archive_files_non_file_type_is_skipped(monkeypatch):
    opts = make_options()
    opts.staging_hvr = 'hdfs://namenode:8020/staging/hvr'
    opts.files = ['/staging/hvr/orders/orders_001.csv']

    mock_info = MagicMock()
    mock_info.type = fs.FileType.NotFound
    opts.connections.hdfs.connection.get_file_info.return_value = mock_info
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    hvrhiveagent.archive_files('orders')

    opts.connections.hdfs.connection.move.assert_not_called()


def test_archive_files_absolute_hdfs_path_used_as_src(monkeypatch):
    opts = make_options()
    opts.staging_hvr = 'hdfs://namenode:8020/staging/hvr'
    opts.files = ['hdfs://namenode:8020/staging/hvr/orders/file.csv']

    mock_info = MagicMock()
    mock_info.type = fs.FileType.File
    opts.connections.hdfs.connection.get_file_info.return_value = mock_info
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    hvrhiveagent.archive_files('orders')

    opts.connections.hdfs.connection.move.assert_called_once()
    src_arg = opts.connections.hdfs.connection.move.call_args[0][0]
    assert src_arg == 'hdfs://namenode:8020/staging/hvr/orders/file.csv'


def test_archive_files_relative_path_prefixed_with_staging_root(monkeypatch):
    opts = make_options()
    opts.staging_hvr = 'hdfs://namenode:8020/staging/hvr'
    opts.files = ['orders/file.csv']

    mock_info = MagicMock()
    mock_info.type = fs.FileType.File
    opts.connections.hdfs.connection.get_file_info.return_value = mock_info
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    hvrhiveagent.archive_files('orders')

    opts.connections.hdfs.connection.move.assert_called_once()
    src_arg = opts.connections.hdfs.connection.move.call_args[0][0]
    assert src_arg == '/staging/hvr/orders/file.csv'
