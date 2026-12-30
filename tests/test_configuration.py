"""Construction, client ownership and cache instance serialization."""

import pickle
from unittest.mock import Mock

import pytest
import redis

from redisk import MAX_TTL_SECS, Cache, Disk, JSONDisk


def test_pickle_preserves_namespace_ttl_and_disk_options(tmp_path):
    with Cache(
        'redis://localhost:6379/0',
        tmp_path,
        prefix='original',
        cache_key_prefix='个性:',
        default_ttl=1.25,
        disk=JSONDisk,
        disk_compress_level=6,
        disk_min_file_size=42,
    ) as cache:
        with pickle.loads(pickle.dumps(cache)) as restored:
            assert restored.cache_key_prefix == cache.cache_key_prefix
            assert restored.default_ttl == 1.25
            assert restored.prefix == 'original'
            assert restored.disk_min_file_size == 42
            assert isinstance(restored.disk, JSONDisk)
            assert restored.disk.compress_level == 6


def test_restore_legacy_cache_state(tmp_path):
    restored = Cache.__new__(Cache)
    restored.__setstate__(('redis://localhost:6379/0', str(tmp_path), 'old', Disk, {}))
    with restored:
        assert restored.cache_key_prefix == b'old:cache:'
        assert restored.default_ttl == MAX_TTL_SECS


def test_positional_disk_from_before_custom_prefixes(
    redis_client, tmp_path, cache_prefix
):
    with Cache(redis_client, tmp_path, cache_prefix, JSONDisk) as cache:
        assert isinstance(cache.disk, JSONDisk)
        assert cache.cache_key_prefix == (cache_prefix + ':cache:').encode()


def test_file_in_place_of_directory_is_rejected(redis_client, tmp_path):
    file = tmp_path / 'file'
    file.touch()
    with pytest.raises(FileExistsError):
        Cache(redis_client, file)


def test_reject_decoded_responses(tmp_path):
    with redis.Redis(decode_responses=True) as client:
        with pytest.raises(ValueError, match='decode_responses'):
            Cache(client, tmp_path)


def test_external_client_is_left_open(redis_client, tmp_path, monkeypatch):
    close = Mock()
    monkeypatch.setattr(redis_client, 'close', close)
    with Cache(redis_client, tmp_path):
        pass
    close.assert_not_called()


def test_settings_checked_before_creating_directories(redis_client, tmp_path):
    folder = tmp_path / 'cache'
    with pytest.raises(ValueError, match='unknown settings'):
        Cache(redis_client, folder, unknown=True)
    assert not folder.exists()


@pytest.mark.parametrize('folder', ['', '$REDISK_EMPTY_PATH'])
def test_empty_directory_cannot_silently_select_the_current_working_tree(
    redis_client, tmp_path, monkeypatch, folder
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv('REDISK_EMPTY_PATH', '')
    with pytest.raises(ValueError, match='offload_folder'):
        Cache(redis_client, folder)


def test_filesystem_root_is_not_an_offload_directory(redis_client, tmp_path):
    with pytest.raises(ValueError, match='offload_folder'):
        Cache(redis_client, tmp_path.anchor)


def test_default_directory_is_isolated(redis_client, tmp_path, monkeypatch):
    monkeypatch.setattr('tempfile.tempdir', str(tmp_path))
    with Cache(redis_client) as cache:
        assert cache.directory == cache.offload_folder
        assert cache.directory.startswith(str(tmp_path / 'redisk-'))


def test_duplicate_disk_is_rejected(redis_client, tmp_path):
    with pytest.raises(ValueError, match='disk specified twice'):
        Cache(redis_client, tmp_path, 'test', JSONDisk, disk=JSONDisk)


def test_pickle_preserves_adjustments_to_live_settings(tmp_path):
    with Cache(offload_folder=tmp_path) as cache:
        cache.statistics = True
        cache.size_limit = 12345
        cache.cull_limit = 0
        cache.eviction_policy = 'none'
        cache.disk.min_file_size = 128
        with pickle.loads(pickle.dumps(cache)) as restored:
            assert restored.statistics
            assert restored.size_limit == 12345
            assert restored.cull_limit == 0
            assert restored.eviction_policy == 'none'
            assert restored.disk_min_file_size == 128
