"""Compatibility of keys, values and tags with the MessagePack wire format."""

import msgpack
import pytest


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
    key = cache.cache_key_prefix + b'm' + msgpack.packb(
        msgpack.ExtType(1, msgpack.packb([1, 'x']))
    )
    redis_client.set(key, msgpack.packb([1.0, 2.0, 'tag', 0, 1, None, 42]), ex=60)
    assert cache.get((1, 'x'), tag=True) == (42, 'tag')
    assert list(cache) == [(1, 'x')]
    cache[1, 'x'] = 'updated'
    assert msgpack.unpackb(redis_client.get(key))[-1] == 'updated'
