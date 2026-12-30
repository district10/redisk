"""Redis entry prefixes must be literal, even for maintenance commands."""

import pytest

from redisk import Cache


@pytest.mark.parametrize(
    'literal,neighbor',
    [('a*', 'abc'), ('b?', 'bb'), ('[cd]', 'c'), ('e\\f', 'ef')],
)
@pytest.mark.parametrize('explicit', [False, True])
def test_literal_prefixes(
    redis_client, tmp_path, cache_prefix, literal, neighbor, explicit
):
    def make_cache(name, directory):
        prefix = cache_prefix + name
        options = {}
        if explicit:
            options['cache_key_prefix'] = (prefix + ':entries:').encode()
            prefix = cache_prefix + directory
        return Cache(redis_client, tmp_path / directory, prefix=prefix, **options)

    cache = make_cache(literal, 'mine')
    other = make_cache(neighbor, 'other')
    other.set('neighbor', 1, tag='shared')
    cache.set('mine', 2, tag='shared')

    assert list(cache) == ['mine']
    assert cache.check(fix=True) == []
    assert cache.evict('shared') == 1
    cache['mine'] = 3
    assert cache.expire(now=float('inf')) == 1
    cache['mine'] = 4
    assert cache.clear() == 1
    assert other['neighbor'] == 1
    assert other.check() == []


@pytest.mark.parametrize('prefix', ['', b'', 42])
def test_invalid_entry_prefix(redis_client, tmp_path, prefix):
    with pytest.raises(ValueError, match='cache_key_prefix'):
        Cache(redis_client, tmp_path, cache_key_prefix=prefix)


def test_index_cannot_target_another_namespace(cache, redis_client):
    other = Cache(redis_client, cache.directory, prefix=cache.prefix + 'other')
    other['neighbor'] = 1
    redis_client.zadd(cache._index_key, {other._rkey('neighbor'): 0})
    cache.size_limit = 0
    cache['mine'] = b'x' * cache.disk_min_file_size
    assert other['neighbor'] == 1
    assert other.check() == []
    assert len(cache) == 0


@pytest.mark.parametrize('reserved', ['meta', 'index', 'files'])
def test_direct_keys_cannot_overwrite_bookkeeping_keys(
    redis_client, tmp_path, cache_prefix, reserved
):
    cache = Cache(
        redis_client,
        tmp_path,
        prefix=cache_prefix + 'store',
        cache_key_prefix=cache_prefix,
    )
    cache['safe'] = b'x' * cache.disk_min_file_size
    # The string key tag is 's', so these keys would encode to 'store:...'.
    key = 'tore:' + reserved
    with pytest.raises(ValueError, match='bookkeeping'):
        cache[key] = 7
    with pytest.raises(ValueError, match='bookkeeping'):
        cache.delete(key)
    with pytest.raises(ValueError, match='bookkeeping'):
        cache.get(key)
    assert cache.check() == []
    assert list(cache) == ['safe']
