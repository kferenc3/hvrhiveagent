"""
Tests for hvrhiveagent._ideal_bucket_count — HDFS-based bucket sizing logic.
"""
import hvrhiveagent
import pyarrow.fs as fs
from unittest.mock import MagicMock
from conftest import make_options


def _file_info(size, file_type=fs.FileType.File):
    info = MagicMock()
    info.type = file_type
    info.size = size
    return info


def test_hdfs_exception_returns_1(monkeypatch):
    opts = make_options()
    opts.connections.hdfs.connection.get_file_info.side_effect = Exception("HDFS unavailable")
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent._ideal_bucket_count('orders') == 1


def test_no_csv_files_returns_1(monkeypatch):
    opts = make_options()
    opts.connections.hdfs.connection.get_file_info.return_value = [
        _file_info(0, fs.FileType.Directory)
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent._ideal_bucket_count('orders') == 1


def test_small_dataset_returns_1(monkeypatch):
    # 7 MB CSV → ~1 MB ORC → fits in 256 MB target → 1 bucket
    opts = make_options()
    opts.connections.hdfs.connection.get_file_info.return_value = [
        _file_info(7 * 1024 * 1024)
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent._ideal_bucket_count('orders') == 1


def test_larger_dataset_returns_power_of_2(monkeypatch):
    # 7 * 512 MB CSV → 512 MB ORC → raw=ceil(512/256)=2 → count=2
    opts = make_options()
    opts.connections.hdfs.connection.get_file_info.return_value = [
        _file_info(7 * 512 * 1024 * 1024)
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent._ideal_bucket_count('orders') == 2


def test_very_large_dataset_clamped_to_256(monkeypatch):
    # 7 * 256 GB → would need thousands of buckets → clamped to 256
    opts = make_options()
    opts.connections.hdfs.connection.get_file_info.return_value = [
        _file_info(7 * 256 * 1024 * 1024 * 1024)
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent._ideal_bucket_count('orders') == 256


def test_exact_target_size_returns_1(monkeypatch):
    # 7 * 256 MB CSV → exactly 256 MB ORC → raw=1 → count=1
    opts = make_options()
    opts.connections.hdfs.connection.get_file_info.return_value = [
        _file_info(7 * 256 * 1024 * 1024)
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)
    assert hvrhiveagent._ideal_bucket_count('orders') == 1
