"""Read-only audits and idempotent repair after interrupted cache operations."""

import warnings
from pathlib import Path

import pytest

from redisk import EmptyDirWarning, UnknownFileWarning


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
        patcher.setattr('os.path.getsize', denied)
        with pytest.raises(PermissionError):
            cache.check(fix=True)
    assert cache['key'] == data
    assert cache.check() == []
