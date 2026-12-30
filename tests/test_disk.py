"""File storage, integrity checks and cleanup."""

import errno
import os
from pathlib import Path

import msgpack
import pytest

from redisk import Cache, Disk


@pytest.mark.parametrize('path_kind', ['absolute', 'parent', 'link', 'linked_dir'])
@pytest.mark.parametrize('portable', [False, True])
def test_invalid_record_paths_never_reach_other_files(
    cache, tmp_path, path_kind, portable, monkeypatch
):
    if portable:
        monkeypatch.delattr(os, 'O_NOFOLLOW_ANY', raising=False)
    root = Path(cache.directory)
    outside = tmp_path / 'other'
    outside.mkdir()
    target = outside / 'data'
    target.write_bytes(b'private')
    if path_kind == 'absolute':
        name = str(target)
    elif path_kind == 'parent':
        name = '../other/data'
    elif path_kind == 'link':
        (root / 'link').symlink_to(target)
        name = 'link'
    else:
        (root / 'link').symlink_to(outside, target_is_directory=True)
        name = 'link/data'

    # Simulate damaged records with a filename that the default Disk would
    # never generate. Exercise each path that consumes this metadata.
    for key in ('delete', 'pop', 'repair'):
        cache[key] = 'value'
        rkey = cache._rkey(key)
        record = msgpack.unpackb(cache._redis.get(rkey))
        record[3:] = [target.stat().st_size, 2, name, None]
        cache._redis.set(rkey, msgpack.packb(record), ex=60)

    assert cache.get('delete') is None
    with pytest.raises(KeyError):
        cache.read('delete')
    assert cache.delete('delete')
    assert cache.pop('pop') is None
    assert cache.check(fix=True)
    assert 'repair' not in cache
    assert target.read_bytes() == b'private'


def test_portable_file_reads_preserve_payload_and_handle_name(cache, monkeypatch):
    monkeypatch.delattr(os, 'O_NOFOLLOW_ANY', raising=False)
    cache.disk.min_file_size = 1
    for value in (b'binary', 'utf-8 文本', {'data': (1, 2)}):
        cache['value'] = value
        assert cache['value'] == value
        if isinstance(value, bytes):
            with cache.read('value') as handle:
                assert Path(handle.name).is_file()
                assert handle.read() == value


def test_file_creation_rejects_linked_subdirectory(
    redis_client, tmp_path, cache_prefix
):
    class FixedDisk(Disk):
        def filename(self, key, value):
            return 'link/data', str(Path(self._directory, 'link', 'data'))

    outside = tmp_path / 'other'
    outside.mkdir()
    cache = Cache(
        redis_client,
        tmp_path / 'offload',
        prefix=cache_prefix,
        disk=FixedDisk,
        disk_min_file_size=0,
    )
    Path(cache.directory, 'link').symlink_to(outside, target_is_directory=True)
    with pytest.raises(OSError):
        cache['value'] = b'test'
    assert not list(outside.iterdir())
    assert not list(cache)


@pytest.mark.parametrize('text', ['中文', 'ééé', 'a\r\nb\rc'])
def test_text_threshold_is_in_bytes_and_newlines_round_trip(cache, text):
    data = text.encode('utf-8')
    cache.disk.min_file_size = len(data) + 1
    cache['text'] = text
    assert cache.volume() == 0
    cache.disk.min_file_size = len(data)
    cache['text'] = text
    assert cache.volume() == len(data)
    assert cache['text'] == text
    assert cache.pop('text') == text
    assert not list(Path(cache.directory).iterdir())


def test_failed_stream_does_not_leave_a_partial_file(cache):
    class FailedStream:
        calls = 0

        def read(self, size):
            self.calls += 1
            if self.calls == 1:
                return b'partial data'
            raise OSError('read failed')

    cache['key'] = 1
    with pytest.raises(OSError, match='read failed'):
        cache.set('key', FailedStream(), read=True)
    assert cache['key'] == 1
    assert not list(Path(cache.directory).iterdir())
    assert cache.check() == []


def test_exclusive_file_creation_preserves_an_existing_value(tmp_path):
    class FixedDisk(Disk):
        def filename(self, key, value):
            return 'fixed', str(tmp_path / 'fixed')

    disk = FixedDisk(tmp_path)
    disk.store(b'first', False)
    with pytest.raises(FileExistsError):
        disk.store(b'second', False)
    assert (tmp_path / 'fixed').read_bytes() == b'first'


@pytest.mark.parametrize('code', [errno.ENOENT, errno.EINVAL, errno.EEXIST])
def test_directory_creation_retries_pruned_shards(cache, code, monkeypatch):
    original = os.makedirs
    calls = []

    def raced(path, *args, **kwargs):
        calls.append(path)
        if len(calls) == 1:
            raise OSError(code, 'concurrently removed directory', path)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(os, 'makedirs', raced)
    data = b'v' * cache.disk_min_file_size
    cache['file'] = data
    assert cache['file'] == data
    assert cache.check() == []


def test_directory_permission_errors_are_not_retried(cache, monkeypatch):
    calls = []

    def denied(path, *args, **kwargs):
        calls.append(path)
        raise PermissionError(errno.EACCES, 'permission denied', path)

    monkeypatch.setattr(os, 'makedirs', denied)
    with pytest.raises(PermissionError):
        cache['file'] = b'v' * cache.disk_min_file_size
    assert len(calls) == 1
