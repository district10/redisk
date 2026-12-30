"""Read-only audits and idempotent repair after interrupted cache operations."""

import warnings
from pathlib import Path

import msgpack
import pytest
import redis

from redisk import Cache, Disk, EmptyDirWarning, UnknownFileWarning


def test_repair_restores_missing_and_incorrect_index_scores(cache, redis_client):
    for key in range(3):
        cache[key] = key
    index = cache._index_key
    expected = redis_client.zrange(index, 0, -1, withscores=True)
    redis_client.zrem(index, cache._rkey(1))
    redis_client.zadd(index, {cache._rkey(2): -1})
    broken = redis_client.zrange(index, 0, -1, withscores=True)

    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        assert len(cache.check()) == 2
    assert redis_client.zrange(index, 0, -1, withscores=True) == broken
    assert len(cache.check(fix=True)) == 2
    assert redis_client.zrange(index, 0, -1, withscores=True) == expected
    assert cache.check(fix=True) == []


def test_repair_prunes_empty_ancestors_in_one_pass(cache):
    root = Path(cache.directory)
    empty = root / 'a' / 'b' / 'c'
    empty.mkdir(parents=True)
    orphan = root / 'other' / 'unknown.val'
    orphan.parent.mkdir()
    orphan.write_bytes(b'orphan')
    issues = cache.check()
    assert {item.category for item in issues} == {UnknownFileWarning, EmptyDirWarning}
    assert empty.exists() and orphan.exists()
    assert cache.check(fix=True)
    assert not list(root.iterdir())
    assert cache.check() == []


@pytest.mark.parametrize('data', [b'broken', b'\x91\x01'])
def test_repair_malformed_envelopes(cache, redis_client, data):
    cache['damaged'] = b'x' * cache.disk_min_file_size
    cache['good'] = 1
    redis_client.set(cache._rkey('damaged'), data, ex=60)
    assert cache.check()
    assert 'damaged' in cache
    assert cache.check(fix=True)
    assert len(cache) == 1
    assert 'damaged' not in cache
    assert cache['good'] == 1
    assert cache.check() == []


def test_repair_bad_counters(cache, redis_client):
    cache['key'] = b'x' * cache.disk_min_file_size
    redis_client.hset(cache._meta_key, mapping={'size': 'invalid', 'count': -1})
    assert cache.check(fix=True)
    assert len(cache) == 1
    assert cache.volume() == cache.disk_min_file_size
    assert cache.check() == []


def test_repair_persistent_entries_with_an_expiry(cache, redis_client):
    cache.set('key', 1, expire=60)
    rkey = cache._rkey('key')
    redis_client.persist(rkey)
    assert cache.check()
    assert redis_client.pttl(rkey) == -1
    assert cache.check(fix=True)
    assert 0 < redis_client.pttl(rkey) <= 60000
    assert cache.check() == []


def test_transient_filesystem_error_does_not_drop_records(cache, monkeypatch):
    data = b'x' * cache.disk_min_file_size
    cache['key'] = data

    def denied(path):
        raise PermissionError(13, 'permission denied', path)

    with monkeypatch.context() as patcher:
        patcher.setattr(cache.disk, '_check_size', denied)
        with pytest.raises(PermissionError):
            cache.check(fix=True)
    assert cache['key'] == data
    assert cache.check() == []


@pytest.mark.parametrize('name', ['index', 'meta', 'files'])
def test_rebuild_bookkeeping_with_wrong_redis_type(cache, redis_client, name):
    cache['inline'] = 1
    blob = b'v' * cache.disk_min_file_size
    cache['file'] = blob
    key = '%s:%s' % (cache.prefix, name)
    redis_client.set(key, b'not the expected type')

    assert cache.check()
    assert redis_client.get(key) == b'not the expected type'
    assert cache.check(fix=True)
    assert cache.check() == []
    assert len(cache) == 2
    assert cache.volume() == len(blob)
    assert cache['inline'] == 1
    assert cache['file'] == blob
    assert cache.clear() == 2


@pytest.mark.parametrize('mode', [2, 3, 4, 88])
def test_repair_invalid_storage_fields(cache, redis_client, mode):
    cache['broken'] = 1
    rkey = cache._rkey('broken')
    data = msgpack.unpackb(redis_client.get(rkey))
    data[4:] = [mode, None, None]
    redis_client.set(rkey, msgpack.packb(data), ex=60)
    assert cache.get('broken', 'missing') == 'missing'
    assert cache.check()
    assert cache.check(fix=True)
    assert 'broken' not in cache
    assert cache.check() == []


def test_repair_does_not_hide_unrelated_redis_errors(cache, redis_client, monkeypatch):
    cache['live'] = 42

    def denied(*args, **kwargs):
        raise redis.ResponseError('permission denied')

    with monkeypatch.context() as patcher:
        patcher.setattr(redis_client, 'hgetall', denied)
        with pytest.raises(redis.ResponseError, match='permission denied'):
            cache.check(fix=True)
    assert cache.check() == []
    assert cache['live'] == 42


def test_repair_respects_custom_disk_modes(redis_client, tmp_path, cache_prefix):
    class CustomDisk(Disk):
        def store(self, value, read, key):
            return 0, 88, None, value

        def fetch(self, mode, filename, value, read):
            assert mode == 88
            return value

    cache = Cache(redis_client, tmp_path, prefix=cache_prefix, disk=CustomDisk)
    cache['key'] = 'ok'
    assert cache.check(fix=True) == []
    assert cache['key'] == 'ok'


@pytest.mark.parametrize('replacement', ['missing', 'link', 'file', 'directory'])
def test_repair_stops_if_the_cache_directory_moves(cache, tmp_path, replacement):
    root = Path(cache.directory)
    moved = tmp_path / 'moved'
    unrelated = tmp_path / 'unrelated'
    unrelated.mkdir()
    target = unrelated / 'keep'
    target.write_bytes(b'not a cache file')
    data = b'x' * cache.disk_min_file_size
    cache['file'] = data
    root.rename(moved)
    if replacement == 'link':
        root.symlink_to(unrelated, target_is_directory=True)
    elif replacement == 'file':
        root.touch()
    elif replacement == 'directory':
        unrelated.rename(root)
        target = root / 'keep'

    with pytest.raises(OSError):
        cache.check(fix=True)
    assert target.read_bytes() == b'not a cache file'
    if replacement == 'directory':
        root.rename(unrelated)
    elif replacement != 'missing':
        root.unlink()
    moved.rename(root)
    assert cache['file'] == data
    assert cache.check() == []


def test_repair_propagates_directory_walk_failures(cache, monkeypatch):
    def denied(path):
        raise PermissionError(13, 'permission denied', path)

    with monkeypatch.context() as patcher:
        patcher.setattr('os.scandir', denied)
        with pytest.raises(PermissionError):
            cache.check(fix=True)


def test_repair_handles_wrong_entry_type_without_losing_batch(cache, redis_client):
    cache['good'] = 1
    cache['damaged'] = b'x' * cache.disk_min_file_size
    key = cache._rkey('damaged')
    redis_client.delete(key)
    redis_client.hset(key, 'value', 'wrong type')

    assert cache.check()
    assert redis_client.hget(key, 'value') == b'wrong type'
    assert cache.check(fix=True)
    assert 'damaged' not in cache
    assert cache['good'] == 1
    assert len(cache) == 1
    assert cache.volume() == 0
    assert cache.check() == []


@pytest.mark.parametrize('position', [0, 1])
def test_repair_propagates_per_command_permission_errors(
    cache, redis_client, monkeypatch, position
):
    cache['good'] = 1
    pipeline = redis_client.pipeline

    def denied_read(**kwargs):
        pipe = pipeline(**kwargs)
        execute = pipe.execute

        def restricted(**options):
            replies = execute(**options)
            replies[position] = redis.ResponseError('NOPERM on key named WRONGTYPE')
            return replies

        pipe.execute = restricted
        return pipe

    with monkeypatch.context() as patcher:
        patcher.setattr(redis_client, 'pipeline', denied_read)
        with pytest.raises(redis.ResponseError, match='NOPERM'):
            cache.check(fix=True)
    assert cache['good'] == 1
    assert cache.check() == []


@pytest.mark.parametrize('replace', [False, True])
def test_root_move_during_scan_cannot_turn_live_files_into_missing_records(
    cache, redis_client, tmp_path, monkeypatch, replace
):
    data = b'x' * cache.disk_min_file_size
    cache['file'] = data
    root = Path(cache.directory)
    moved = tmp_path / 'moved'
    scan = redis_client.scan_iter

    def move_after_scan(**options):
        yield from scan(**options)
        root.rename(moved)
        if replace:
            root.mkdir()

    with monkeypatch.context() as patcher:
        patcher.setattr(redis_client, 'scan_iter', move_after_scan)
        with pytest.raises(OSError):
            cache.check(fix=True)
    if replace:
        root.rmdir()
    moved.rename(root)
    assert cache['file'] == data
    assert cache.check() == []


def test_root_replacement_during_directory_walk_preserves_other_files(
    cache, tmp_path, monkeypatch
):
    root = Path(cache.directory)
    (root / 'file').write_bytes(b'orphan')
    moved = tmp_path / 'moved'

    def replace_before_cleanup(directory, **kwargs):
        root.rename(moved)
        root.mkdir()
        (root / 'file').write_bytes(b'unrelated')
        yield directory, [], ['file']

    with monkeypatch.context() as patcher:
        patcher.setattr('os.walk', replace_before_cleanup)
        with pytest.raises(OSError):
            cache.check(fix=True)
    assert (root / 'file').read_bytes() == b'unrelated'
    assert (moved / 'file').read_bytes() == b'orphan'
