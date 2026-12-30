"""Default reads remain a single GET regardless of where a value lives."""

import os
from unittest.mock import patch

import pytest


@pytest.mark.parametrize('value', [1, b'x' * 32768])
def test_one_get_and_no_writes(cache, redis_client, value):
    cache['key'] = value
    execute = redis_client.execute_command
    with patch.object(redis_client, 'execute_command', wraps=execute) as commands:
        assert cache.get('key') == value
        assert cache.get('missing') is None
    assert [call.args[0] for call in commands.call_args_list] == ['GET', 'GET']


@pytest.mark.parametrize('method', ['get', 'pop'])
@pytest.mark.parametrize('expire_time', [False, True])
@pytest.mark.parametrize('tag', [False, True])
def test_result_shapes(cache, method, expire_time, tag):
    read = getattr(cache, method)

    def expected(value, expiry=None, label=None):
        fields = [value]
        if expire_time:
            fields.append(expiry)
        if tag:
            fields.append(label)
        return tuple(fields) if len(fields) > 1 else value

    def lookup():
        return read('key', 'missing', expire_time=expire_time, tag=tag)

    assert lookup() == expected('missing')
    cache.set('key', None, tag='tag')
    _, expiry = cache.get('key', expire_time=True)
    assert lookup() == expected(None, expiry, 'tag')
    cache.set('key', b'x' * cache.disk_min_file_size, tag='lost')
    with cache.read('key') as reader:
        path = reader.name
    os.remove(path)
    assert lookup() == expected('missing')
    assert ('key' in cache) is (method == 'get')


@pytest.mark.parametrize('method,default', [('delete', False), ('pop', None)])
def test_losing_a_delete_race_is_a_miss(
    cache, redis_client, monkeypatch, method, default
):
    cache['key'] = 42
    original = redis_client.delete

    def already_removed(key):
        with monkeypatch.context() as patcher:
            patcher.setattr(redis_client, 'delete', original)
            assert cache.delete('key')
        return original(key)

    monkeypatch.setattr(redis_client, 'delete', already_removed)
    assert getattr(cache, method)('key') is default
    assert len(cache) == 0
    assert cache.check() == []
