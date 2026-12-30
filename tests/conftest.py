"""Test fixtures for redisk.

By default tests run against an in-process fake Redis (fakeredis), so no
server is needed. To run against a real Redis or Kvrocks server, set the
environment variable REDISK_TEST_REDIS_URL, for example:

    REDISK_TEST_REDIS_URL=redis://localhost:6666/0 pytest
"""

import os
import uuid

import pytest

import redisk


def make_redis_client():
    url = os.environ.get('REDISK_TEST_REDIS_URL')

    if url:
        import redis

        return redis.Redis.from_url(url)

    fakeredis = pytest.importorskip('fakeredis')
    return fakeredis.FakeStrictRedis()


@pytest.fixture
def redis_client():
    client = make_redis_client()
    yield client
    client.close()


@pytest.fixture
def cache_prefix(redis_client):
    """Give each test its own namespace, including custom Disk clients."""
    prefix = 'redisk-test-%s:' % uuid.uuid4().hex
    yield prefix

    # Finish scanning before deleting so a shrinking keyspace cannot skip
    # a page. Include custom prefixes derived from the same test namespace.
    keys = list(redis_client.scan_iter(match=prefix.encode() + b'*', count=1000))
    if keys:
        redis_client.delete(*keys)


@pytest.fixture
def cache(redis_client, tmp_path, cache_prefix):
    with redisk.Cache(
        redis_client, tmp_path / 'offload', prefix=cache_prefix
    ) as cache:
        yield cache
