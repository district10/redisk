"""Eviction, expiry and index consistency across more than one Redis page."""

import pytest


@pytest.mark.parametrize('method', ['set', 'add', 'incr'])
def test_reusing_expired_key_counts_it_once(cache, redis_client, method):
    cache['key'] = 5
    # Model Redis TTL expiry deterministically, leaving the index untouched.
    redis_client.delete(cache._rkey('key'))
    getattr(cache, method)('key', 7)
    assert len(cache) == 1
    assert cache.expire() == 0
    assert cache.check() == []


def test_clear_reconciles_stale_members_and_preserves_stats(cache, redis_client):
    cache.stats(enable=True)
    cache['stale'] = 1
    cache['live'] = 2
    assert cache.get('live') == 2
    redis_client.delete(cache._rkey('stale'))
    assert cache.clear() == 1
    assert cache.expire() == 0
    assert len(cache) == 0
    assert cache.stats() == (1, 0)
    assert cache.check() == []


@pytest.mark.parametrize('action', ['clear', 'evict', 'expire'])
def test_multi_page_maintenance(cache, action):
    for i in range(305):
        cache.set(i, i, tag='all')
    if action == 'evict':
        removed = cache.evict('all')
    elif action == 'expire':
        removed = cache.expire(now=float('inf'))
    else:
        removed = cache.clear()
    assert removed == 305
    assert not list(cache)
    assert len(cache) == 0
    assert cache.check() == []


def test_scan_duplicates_are_not_counted_twice(cache, redis_client, monkeypatch):
    cache['one'] = 1
    cache['two'] = 2
    keys = [cache._rkey(k) for k in ('one', 'two', 'one')]
    monkeypatch.setattr(redis_client, 'scan_iter', lambda **kwargs: iter(keys))
    assert cache.check(fix=True) == []
    assert len(cache) == 2
    assert cache.clear() == 2
    assert len(cache) == 0
