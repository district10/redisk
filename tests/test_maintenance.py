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


@pytest.mark.parametrize('manual', [False, True])
def test_evict_only_enough_file_backed_entries(cache, manual):
    blob = b'x' * cache.disk_min_file_size
    cache.size_limit = 2 * len(blob)
    if manual:
        cache.cull_limit = 0
    cache['inline'] = 7
    for key in range(3):
        cache[key] = blob

    if manual:
        assert cache.cull() == 1
    assert set(cache) == {'inline', 1, 2}
    assert cache.volume() == cache.size_limit
    assert cache.check() == []


def test_inline_values_do_not_consume_cull_limit(cache):
    for i in range(115):
        cache[i] = i
    cache.cull_limit = 1
    cache.size_limit = 0
    cache['file'] = b'x' * cache.disk_min_file_size
    assert set(cache) == set(range(115))
    assert cache.volume() == 0


def test_automatic_limit_is_distinct_from_manual_cull(cache):
    blob = b'x' * cache.disk_min_file_size
    cache.cull_limit = 1
    for i in range(3):
        cache[i] = blob
    cache.size_limit = 0
    cache[3] = blob
    assert set(cache) == {1, 2, 3}
    assert cache.cull() == 3
    assert cache.check() == []


@pytest.mark.parametrize('action', ['expire', 'cull', 'clear'])
def test_server_expiry_reclaims_file_and_budget(cache, redis_client, action):
    cache['file'] = b'x' * cache.disk_min_file_size
    redis_client.delete(cache._rkey('file'))
    assert cache.get('file') is None
    assert getattr(cache, action)() == (0 if action == 'clear' else 1)
    assert cache.volume() == 0
    assert len(cache) == 0
    assert cache.check() == []


@pytest.mark.parametrize('method', ['set', 'add', 'incr'])
def test_reuse_after_expiry_reclaims_old_file(cache, redis_client, method):
    cache['key'] = b'x' * cache.disk_min_file_size
    redis_client.delete(cache._rkey('key'))
    getattr(cache, method)('key', 7)
    assert cache['key'] == 7
    assert cache.volume() == 0
    assert len(cache) == 1
    assert cache.check() == []


def test_stale_files_do_not_force_live_files_out_of_cache(cache, redis_client):
    blob = b'x' * cache.disk_min_file_size
    cache.size_limit = len(blob)
    cache['expired'] = blob
    redis_client.delete(cache._rkey('expired'))
    cache['live'] = blob
    assert cache['live'] == blob
    assert cache.volume() == len(blob)
    assert cache.check() == []


def test_repair_backfills_file_references_for_legacy_records(cache, redis_client):
    blob = b'x' * cache.disk_min_file_size
    cache['old'] = blob
    redis_client.delete(cache._files_key)
    assert cache.check()
    assert not redis_client.exists(cache._files_key)
    assert cache.check(fix=True)
    assert cache.check() == []
    assert cache['old'] == blob
    redis_client.delete(cache._rkey('old'))
    assert cache.expire() == 1
    assert not redis_client.exists(cache._files_key)
    assert cache.volume() == 0
    assert cache.check() == []


def test_expired_file_replaced_by_another_file(cache, redis_client):
    blob = b'x' * cache.disk_min_file_size
    cache['key'] = blob
    redis_client.delete(cache._rkey('key'))
    assert cache.add('key', blob * 2)
    assert cache['key'] == blob * 2
    assert cache.volume() == len(blob) * 2
    assert len(cache) == 1
    assert cache.check() == []


@pytest.mark.parametrize('operation', ['evict', 'check', 'clear'])
def test_bulk_maintenance_uses_bounded_non_transactional_batches(
    cache, redis_client, monkeypatch, operation
):
    for i in range(223):
        cache[i] = i

    sizes = []
    original = redis_client.pipeline

    def pipeline(*, transaction):
        assert not transaction
        pipe = original(transaction=transaction)
        execute = pipe.execute

        def record_size(**kwargs):
            sizes.append(len(pipe))
            return execute(**kwargs)

        pipe.execute = record_size
        return pipe

    monkeypatch.setattr(redis_client, 'pipeline', pipeline)
    if operation == 'evict':
        assert cache.evict('missing') == 0
    elif operation == 'clear':
        assert cache.clear() == 223
    else:
        assert cache.check() == []
    assert 2 <= len(sizes) < 20
    assert max(sizes) <= 200


def test_bulk_expiry_and_eviction_release_only_matching_files(cache, redis_client):
    cache.disk.min_file_size = 16
    keys = range(211)
    for i in keys:
        cache.set(i, b'x' * (i + 16), tag=i % 2)
    redis_client.delete(*(cache._rkey(i) for i in keys if i % 3 == 0))
    assert cache.expire() == sum(i % 3 == 0 for i in keys)
    assert cache.evict(1) == sum(i % 2 and i % 3 != 0 for i in keys)
    kept = {i for i in keys if i % 2 == 0 and i % 3 != 0}
    assert set(cache) == kept
    assert len(cache) == len(kept)
    assert cache.volume() == sum(i + 16 for i in kept)
    assert cache.check() == []
    assert cache.clear() == len(kept)
    assert cache.volume() == 0
    assert cache.check() == []


def test_reclaim_newer_expired_file_before_evicting_older_live_file(
    cache, redis_client
):
    blob = b'x' * cache.disk_min_file_size
    cache.size_limit = 2 * len(blob)
    cache['old'] = blob
    cache['expired'] = blob
    redis_client.delete(cache._rkey('expired'))
    cache['new'] = blob
    assert set(cache) == {'old', 'new'}
    assert cache.volume() == 2 * len(blob)
    assert cache.check() == []


def test_eviction_spans_multiple_pages_and_stops_at_the_limit(cache):
    cache.disk.min_file_size = 10
    cache.cull_limit = 0
    cache.size_limit = 40
    for key in range(227):
        cache[key] = key if key % 2 else b'x' * 10
    assert cache.cull() == 110
    assert set(cache) == set(range(1, 227, 2)) | {220, 222, 224, 226}
    assert cache.volume() == 40
    assert cache.check() == []


def test_repair_with_paged_index_and_offload_references(
    cache, redis_client, monkeypatch
):
    monkeypatch.setattr('redisk._index._INDEX_PAGE_SIZE', 5)
    cache.disk.min_file_size = 1
    keys = [b'\0*' + bytes([i]) for i in range(23)]
    for key in keys:
        cache[key] = b'file'
    assert cache.check() == []

    redis_client.zrem(cache._index_key, cache._rkey(keys[0]))
    redis_client.zadd(cache._index_key, {b'foreign': 0})
    redis_client.delete(cache._rkey(keys[-1]))
    assert cache.check(fix=True)
    assert cache.check() == []
    assert set(cache) == set(keys[:-1])
    assert cache.volume() == 22 * len(b'file')
    assert cache.clear() == 22
    assert cache.check() == []


def test_lost_metadata_does_not_expose_negative_count_or_disk_usage(
    cache, redis_client
):
    cache['file'] = b'size' * cache.disk_min_file_size
    redis_client.delete(cache._meta_key)
    assert cache.delete('file')
    assert len(cache) == 0
    assert cache.volume() == 0
    # The audit still sees and repairs the raw inconsistent counters.
    assert cache.check(fix=True)
    assert cache.check() == []
    cache['new'] = b'v' * cache.disk_min_file_size
    assert len(cache) == 1
    assert cache.volume() == cache.disk_min_file_size
