"""Compatibility of keys, values and tags with the MessagePack wire format."""

import msgpack
import pytest

from redisk import Cache, Disk, JSONDisk


@pytest.mark.parametrize('min_file_size', [0, 32 * 1024])
def test_non_string_map_keys(cache, min_file_size):
    cache.disk.min_file_size = min_file_size
    key = {3: {('nested', 4): [b'value']}}
    value = {None: 'a', 7: 'b', 1.5: 'c', ('a', b'b'): {False: ()}}
    tag = {(1, 2): {7: 'blue'}}

    assert cache.set(key, value, tag=tag)
    assert list(cache) == [key]
    assert cache.get(key, tag=True) == (value, tag)
    assert cache.evict(tag) == 1
    assert cache.check() == []


def test_read_existing_record_and_preserve_typed_key_format(cache, redis_client):
    # v0.2.0 used an array of seven fields and extension 1 for tuples.
    key = (
        cache.cache_key_prefix
        + b'm'
        + msgpack.packb(msgpack.ExtType(1, msgpack.packb([1, 'x'])))
    )
    redis_client.set(key, msgpack.packb([1.0, 2.0, 'tag', 0, 1, None, 42]), ex=60)
    assert cache.get((1, 'x'), tag=True) == (42, 'tag')
    assert list(cache) == [(1, 'x')]
    cache[1, 'x'] = 'updated'
    assert msgpack.unpackb(redis_client.get(key))[-1] == 'updated'


@pytest.mark.parametrize('disk', [Disk, JSONDisk])
def test_typed_memo_keys_remain_usable_after_iteration(
    redis_client, tmp_path, cache_prefix, disk
):
    cache = Cache(redis_client, tmp_path, prefix=cache_prefix, disk=disk)
    calls = []

    @cache.memoize(name='sum', typed=True, ignore={'ignored'})
    def total(a, *, b, c, ignored):
        calls.append(a)
        return a + b + c

    assert total(1, b=2, c=3, ignored=0) == 6
    assert total(1, c=3, b=2, ignored=99) == 6
    assert total(1.0, c=3, b=2, ignored=99) == 6.0
    assert len(calls) == 2
    keys = list(cache)
    assert len(keys) == 2
    for key in keys:
        assert key[-1] == 'builtins.int'
        assert cache.pop(key) == 6
    assert cache.check() == []


def test_zero_expiry_memoize_reads_but_does_not_write(cache):
    @cache.memoize(expire=0)
    def compute(value):
        return value * 2

    assert compute(2) == 4
    assert not len(cache)
    cache[compute.__cache_key__(2)] = 5
    assert compute(2) == 5


def test_memoize_requires_parentheses(cache):
    with pytest.raises(TypeError, match='name cannot be callable'):
        cache.memoize(lambda x: x)


def test_typed_key_keeps_legacy_extension_bytes(cache):
    @cache.memoize(name='legacy', typed=True)
    def identity(value):
        return value

    key = identity.__cache_key__(3)
    items = msgpack.packb(['legacy', 3, None, msgpack.ExtType(2, b'builtins.int')])
    legacy = cache.cache_key_prefix + b'm' + msgpack.packb(msgpack.ExtType(1, items))
    assert cache._rkey(key) == legacy
    assert identity(3) == 3
    assert cache._rkey(next(iter(cache))) == legacy
