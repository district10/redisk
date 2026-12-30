"""A file belongs to a Redis entry once its SET succeeds."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest
import redis

from redisk import MAX_TTL_SECS, Cache, JSONDisk


@pytest.mark.parametrize('method', ['set', 'add'])
def test_unencodable_tag_leaves_no_file(cache, method):
    with pytest.raises(TypeError):
        getattr(cache, method)('key', b'x' * cache.disk_min_file_size, tag=object())
    assert not list(Path(cache.directory).iterdir())
    assert cache.check() == []


@pytest.mark.parametrize('method', ['set', 'add', 'incr'])
def test_set_failure_discards_only_the_new_file(
    redis_client, tmp_path, cache_prefix, monkeypatch, method
):
    cache = Cache(
        redis_client, tmp_path, prefix=cache_prefix, disk=JSONDisk, disk_min_file_size=0
    )
    if method != 'add':
        cache['key'] = 41

    def reject(*args, **kwargs):
        raise redis.ResponseError('write rejected')

    monkeypatch.setattr(redis_client, 'set', reject)
    with pytest.raises(redis.ResponseError, match='write rejected'):
        getattr(cache, method)('key', 1)
    assert cache.get('key') == (None if method == 'add' else 41)
    assert cache.check() == []


def test_index_failure_keeps_published_file(cache, redis_client):
    old = b'a' * cache.disk_min_file_size
    new = b'b' * cache.disk_min_file_size
    cache['key'] = old
    # A server-side type error leaves SET successful and ZADD rejected.
    redis_client.set(cache._index_key, b'invalid index')
    with pytest.raises(redis.ResponseError):
        cache['key'] = new
    assert cache['key'] == new
    assert len(list(Path(cache.directory).rglob('*.val'))) == 1


def test_lost_set_reply_keeps_published_file(cache, redis_client, monkeypatch):
    original = redis_client.set

    def lose_reply(*args, **kwargs):
        original(*args, **kwargs)
        raise redis.TimeoutError('lost reply')

    monkeypatch.setattr(redis_client, 'set', lose_reply)
    data = b'x' * cache.disk_min_file_size
    with pytest.raises(redis.TimeoutError, match='lost reply'):
        cache.set('key', data)
    assert cache['key'] == data


@pytest.mark.parametrize('method', ['set', 'add', 'incr', 'decr'])
def test_fractional_default_ttl(redis_client, tmp_path, cache_prefix, method):
    cache = Cache(redis_client, tmp_path, prefix=cache_prefix, default_ttl=12.5)
    getattr(cache, method)('key', 1)
    ttl = redis_client.pttl(cache._rkey('key'))
    assert 11500 <= ttl <= 12500
    assert cache.touch('key', expire=120)
    assert cache.touch('key')
    assert 11500 <= redis_client.pttl(cache._rkey('key')) <= 12500


def test_incr_preserves_remaining_ttl_and_tag(cache, redis_client):
    cache.set('key', 2, expire=10.5, tag='number')
    before = redis_client.pttl(cache._rkey('key'))
    assert cache.incr('key') == 3
    assert 0 < redis_client.pttl(cache._rkey('key')) <= before
    assert cache.get('key', tag=True) == (3, 'number')


def test_incr_gives_persistent_records_a_bounded_ttl(cache, redis_client):
    cache['key'] = 1
    rkey = cache._rkey('key')
    redis_client.persist(rkey)
    assert cache.incr('key') == 2
    assert 0 < redis_client.pttl(rkey) <= MAX_TTL_SECS * 1000


@pytest.mark.parametrize('default', [None, 20])
def test_incr_expiry_between_get_and_pttl(cache, redis_client, monkeypatch, default):
    cache['key'] = 1

    def expire(rkey):
        redis_client.delete(rkey)
        return -2

    with monkeypatch.context() as patch:
        patch.setattr(redis_client, 'pttl', expire)
        if default is None:
            with pytest.raises(KeyError):
                cache.incr('key', default=default)
            assert 'key' not in cache
            return
        assert cache.incr('key', default=default) == 21
    assert redis_client.pttl(cache._rkey('key')) > 0


def test_touch_does_not_recreate_a_vanished_key(cache, redis_client, monkeypatch):
    cache['key'] = 1
    original = redis_client.set

    def expire_then_set(rkey, *args, **kwargs):
        redis_client.delete(rkey)
        return original(rkey, *args, **kwargs)

    monkeypatch.setattr(redis_client, 'set', expire_then_set)
    assert not cache.touch('key')
    assert 'key' not in cache


@pytest.mark.parametrize('remaining', [-2, -1, 0])
def test_size_repair_never_writes_without_ttl(
    cache, redis_client, monkeypatch, remaining
):
    cache['key'] = b'x' * cache.disk_min_file_size
    with cache.read('key') as reader:
        path = Path(reader.name)
    path.write_bytes(b'changed')
    rkey = cache._rkey('key')

    def remaining_ttl(key):
        if remaining == -2:
            redis_client.delete(key)
        return remaining

    with monkeypatch.context() as patch:
        patch.setattr(redis_client, 'pttl', remaining_ttl)
        assert cache.check(fix=True)
    ttl = redis_client.pttl(rkey)
    assert ttl == -2 or 0 <= ttl <= MAX_TTL_SECS * 1000
    if remaining == -2:
        assert ttl == -2
    if remaining == -1:
        assert ttl > 0


def test_default_ttl_cap(redis_client, tmp_path, cache_prefix):
    cache = Cache(
        redis_client, tmp_path, prefix=cache_prefix, default_ttl=MAX_TTL_SECS * 2
    )
    assert cache.default_ttl == MAX_TTL_SECS
    cache.incr('key')
    assert 0 < redis_client.pttl(cache._rkey('key')) <= MAX_TTL_SECS * 1000


def test_slow_stream_replaces_the_value_live_at_publication(cache):
    cache['key'] = 'inline'
    other = b'o' * cache.disk_min_file_size

    class Stream:
        done = False

        def read(self, size):
            if self.done:
                return b''
            self.done = True
            cache['key'] = other
            return b'last value'

    cache.set('key', Stream(), read=True)
    assert cache['key'] == b'last value'
    assert cache.volume() == len(b'last value')
    assert cache.check() == []


def test_delayed_bookkeeping_never_removes_a_newer_file(
    cache, redis_client, monkeypatch
):
    original = redis_client.set
    newer = b'b' * cache.disk_min_file_size

    def another_writer(*args, **kwargs):
        result = original(*args, **kwargs)
        with monkeypatch.context() as patcher:
            patcher.setattr(redis_client, 'set', original)
            cache['key'] = newer
        return result

    monkeypatch.setattr(redis_client, 'set', another_writer)
    cache['key'] = b'a' * cache.disk_min_file_size
    assert cache['key'] == newer
    assert cache.volume() == len(newer)
    assert cache.check() == []


def test_set_get_fallback_for_older_servers(cache, redis_client, monkeypatch):
    original = redis_client.set
    probes = []

    def legacy_set(*args, **kwargs):
        if kwargs.get('get'):
            probes.append(1)
            raise redis.ResponseError('syntax error')
        return original(*args, **kwargs)

    monkeypatch.setattr(redis_client, 'set', legacy_set)
    cache['key'] = b'a' * cache.disk_min_file_size
    cache['key'] = 'updated'
    assert cache['key'] == 'updated'
    assert cache.check() == []
    assert len(probes) == 1


def test_overwrite_recovers_file_info_from_a_damaged_envelope(cache, redis_client):
    cache['key'] = b'a' * cache.disk_min_file_size
    redis_client.set(cache._rkey('key'), b'broken', ex=60)
    cache['key'] = 'replaced'
    assert cache['key'] == 'replaced'
    assert cache.volume() == 0
    assert cache.check() == []


@pytest.mark.parametrize('method', ['set', 'add'])
def test_replayed_set_does_not_unlink_the_committed_file(
    cache, redis_client, monkeypatch, method
):
    if method == 'set':
        cache['key'] = b'previous' * cache.disk_min_file_size
    original = redis_client.set

    def retry_after_lost_reply(*args, **kwargs):
        original(*args, **kwargs)
        return original(*args, **kwargs)

    data = b'x' * cache.disk_min_file_size
    monkeypatch.setattr(redis_client, 'set', retry_after_lost_reply)
    assert getattr(cache, method)('key', data)
    assert cache['key'] == data
    assert cache.volume() == len(data)
    assert cache.check() == []


@pytest.mark.parametrize('initial', [b'initial file', b'i'])
@pytest.mark.parametrize('first', [b'first file', b'f'])
@pytest.mark.parametrize('second', [b'second file', b's'])
def test_delayed_overwrite_keeps_the_latest_file_reference(
    cache, redis_client, monkeypatch, initial, first, second
):
    cache.disk.min_file_size = 4
    cache['key'] = initial
    original = redis_client.set

    def delayed_set(*args, **kwargs):
        result = original(*args, **kwargs)
        with monkeypatch.context() as patcher:
            patcher.setattr(redis_client, 'set', original)
            cache['key'] = second
        return result

    monkeypatch.setattr(redis_client, 'set', delayed_set)
    cache['key'] = first
    assert cache['key'] == second
    assert cache.check() == []
    redis_client.delete(cache._rkey('key'))
    assert cache.expire() == 1
    assert cache.volume() == 0
    assert cache.check() == []


def test_regular_writes_do_not_requery_size_after_updating_index(
    cache, redis_client, monkeypatch
):
    def unexpected_read(*args, **kwargs):
        pytest.fail('separate HGET for write-side budget check')

    with monkeypatch.context() as patcher:
        patcher.setattr(redis_client, 'hget', unexpected_read)
        cache['key'] = 'first'
        cache['key'] = 'second'
        cache['key'] = b'x' * cache.disk_min_file_size
        cache['key'] = 'inline again'
    assert cache.volume() == 0
    assert cache.check() == []


def test_concurrent_add_keeps_only_the_winning_file(cache):
    start = Barrier(8)

    def add(value):
        start.wait(timeout=10)
        return cache.add('key', value)

    values = [bytes([i]) * cache.disk_min_file_size for i in range(8)]
    with ThreadPoolExecutor(max_workers=8) as workers:
        results = list(workers.map(add, values))
    assert results.count(True) == 1
    assert cache['key'] == values[results.index(True)]
    assert len(cache) == 1
    assert cache.volume() == cache.disk_min_file_size
    assert cache.check() == []


@pytest.mark.parametrize('first', [b'first file', b'f'])
@pytest.mark.parametrize('second', [b'second file', b's'])
def test_overwrite_between_index_update_and_accounting(
    cache, redis_client, monkeypatch, first, second
):
    cache.disk.min_file_size = 4
    cache['key'] = b'original'
    original = redis_client.pipeline

    def interleaved(**options):
        pipe = original(**options)
        execute = pipe.execute

        def delayed_reply(**kwargs):
            replies = execute(**kwargs)
            cache['key'] = second
            return replies

        pipe.execute = delayed_reply
        monkeypatch.setattr(redis_client, 'pipeline', original)
        return pipe

    monkeypatch.setattr(redis_client, 'pipeline', interleaved)
    cache['key'] = first
    assert cache['key'] == second
    assert cache.check() == []
    assert cache.clear() == 1
    assert cache.volume() == 0
    assert cache.check() == []


def test_legacy_overwrite_reclaims_an_unobserved_predecessor(
    cache, redis_client, monkeypatch
):
    # Both clients read an empty key before either legacy SET succeeds.
    cache._set_get = False
    original = redis_client.set
    first = b'a' * cache.disk_min_file_size
    second = b'b' * (cache.disk_min_file_size + 1)

    def delayed_set(*args, **kwargs):
        reply = original(*args, **kwargs)
        with monkeypatch.context() as patcher:
            patcher.setattr(redis_client, 'set', original)
            patcher.setattr(redis_client, 'get', lambda key: None)
            cache['key'] = second
        return reply

    monkeypatch.setattr(redis_client, 'set', delayed_set)
    cache['key'] = first
    assert cache['key'] == second
    assert cache.volume() == len(second)
    assert cache.check() == []


def test_third_writer_arriving_during_index_correction(
    cache, redis_client, monkeypatch
):
    cache.disk.min_file_size = 4
    cache['key'] = b'initial'
    original_set = redis_client.set
    get_record = cache._index.get_record

    def delayed_set(*args, **kwargs):
        result = original_set(*args, **kwargs)
        monkeypatch.setattr(redis_client, 'set', original_set)
        cache['key'] = b'second'
        monkeypatch.setattr(cache._index, 'get_record', delayed_read)
        return result

    def delayed_read(rkey):
        result = get_record(rkey)
        monkeypatch.setattr(cache._index, 'get_record', get_record)
        cache['key'] = b'third value'
        return result

    monkeypatch.setattr(redis_client, 'set', delayed_set)
    cache['key'] = b'first'
    assert cache['key'] == b'third value'
    assert cache.check() == []
    assert cache.clear() == 1
    assert cache.check() == []


@pytest.mark.parametrize('legacy', [False, True])
def test_replayed_inline_add_recovers_the_index_without_claiming_ownership(
    cache, redis_client, monkeypatch, legacy
):
    if legacy:
        cache._set_get = False
    original = redis_client.set

    def retry_after_lost_reply(*args, **kwargs):
        original(*args, **kwargs)
        return original(*args, **kwargs)

    monkeypatch.setattr(redis_client, 'set', retry_after_lost_reply)
    assert not cache.add('key', 42)
    assert cache['key'] == 42
    assert len(cache) == 1
    assert cache.check() == []


def test_equal_inline_records_never_prove_a_successful_add(cache, monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr('redisk.core.time', SimpleNamespace(time=lambda: 1234.5))
    assert cache.add('key', 42)
    assert not cache.add('key', 42)
    assert len(cache) == 1
    assert cache.check() == []


def test_nx_get_can_be_unsupported_independently_of_set_get(
    cache, redis_client, monkeypatch
):
    original = redis_client.set
    probes = []

    def reject_combination(*args, **kwargs):
        if kwargs.get('get'):
            probes.append(kwargs.get('nx', False))
            if kwargs.get('nx'):
                raise redis.ResponseError('syntax error')
        return original(*args, **kwargs)

    monkeypatch.setattr(redis_client, 'set', reject_combination)
    assert cache.add('key', 1)
    assert not cache.add('key', 2)
    cache['key'] = 3
    assert probes == [True, False]
    assert cache['key'] == 3
    assert cache.check() == []
