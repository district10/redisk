"""Core Redis and file backed cache API.

Derived from python-diskcache (diskcache/core.py) by Grant Jenks, with the
SQLite key/value store replaced by Redis (or Kvrocks). Only simple Redis
commands are used: GET, SET (with PX/NX), DEL, EXISTS, PTTL, SCAN, and
hash/sorted-set commands for bookkeeping. No Lua scripts, and reads never
update TTLs or access metadata.

Large values are offloaded to files in a local directory, exactly like
diskcache's ``Disk`` serialization.

All data written to Redis is bytes. Serialization uses msgpack (never
pickle): keys, values, tags, and the metadata record must be
msgpack-serializable (None, bool, int, float, str, bytes, list, dict, and
tuple, which is preserved via a msgpack extension type).
"""

import errno
import functools as ft
import math
import os
import os.path as op
import re
import tempfile
import time
import warnings
from collections import namedtuple
from contextlib import suppress
from itertools import islice

import redis

from ._codec import _decode_key, _dumps, _encode_key, _loads, full_name
from .disk import ENOVAL, Disk

# Preserve imports and pickles referring to the original redisk.core names.
from .disk import UNKNOWN as UNKNOWN
from .disk import Constant as Constant
from .disk import EmptyDirWarning as EmptyDirWarning
from .disk import JSONDisk as JSONDisk
from .disk import UnknownFileWarning as UnknownFileWarning

# Maximum time-to-live for cache entries, in seconds. Every entry must have
# a TTL: when `expire` is not given, MAX_TTL_SECS is used, and larger values
# are clamped to it. Nothing is stored permanently, neither in Redis nor on
# disk.
MAX_TTL_SECS = 7 * 24 * 60 * 60  # 7 days

DEFAULT_SETTINGS = {
    'statistics': 0,  # False
    'eviction_policy': 'least-recently-stored',
    'size_limit': 2**30,  # 1gb
    'cull_limit': 10,
    'disk_min_file_size': 2**15,  # 32kb
}

# Eviction policies that do not require writes during reads. The
# 'least-recently-used' and 'least-frequently-used' policies from diskcache
# are intentionally unsupported: they update access metadata on every get,
# which this package avoids by design.
EVICTION_POLICY = (
    'none',
    'least-recently-stored',
)

# Record stored (msgpack-encoded) as the Redis value for each cache entry.
_Record = namedtuple(
    '_Record',
    'store_time expire_time tag size mode filename value',
)


_BATCH_SIZE = 100


def _batches(items):
    iterator = iter(items)
    while batch := list(islice(iterator, _BATCH_SIZE)):
        yield batch


def args_to_key(base, args, kwargs, typed, ignore):
    """Create cache key out of function arguments.

    :param tuple base: base of key
    :param tuple args: function arguments
    :param dict kwargs: function keyword arguments
    :param bool typed: include types in cache key
    :param set ignore: positional or keyword args to ignore
    :return: cache key tuple

    """
    args = tuple(arg for index, arg in enumerate(args) if index not in ignore)
    key = base + args + (None,)

    if kwargs:
        kwargs = {key: val for key, val in kwargs.items() if key not in ignore}
        sorted_items = sorted(kwargs.items())

        for item in sorted_items:
            key += item

    if typed:
        key += tuple(type(arg) for arg in args)

        if kwargs:
            key += tuple(type(value) for _, value in sorted_items)

    return key


class Cache:
    """Redis and file backed cache.

    Each entry is a single Redis key holding a msgpack-encoded record with
    the entry metadata and (for small values) the value itself. Values
    larger than ``disk_min_file_size`` are written to files below
    ``offload_folder`` and the record holds the filename instead.

    Expiry uses native Redis TTLs (``SET ... PX``). Every entry has a TTL:
    when `expire` is not given, ``MAX_TTL_SECS`` (7 days) is used, and larger
    values are clamped to it. Nothing is stored permanently. Reads are a
    single GET: they never update TTLs or access metadata.
    """

    def __init__(
        self,
        redis_conn_url='redis://localhost:6379/0',
        offload_folder=None,
        prefix='redisk',
        cache_key_prefix=None,
        default_ttl=None,
        disk=Disk,
        **settings,
    ):
        """Initialize cache instance.

        :param redis_conn_url: Redis connection URL (for example
            ``redis://localhost:6379/0`` or ``rediss://`` for TLS) or an
            already-constructed client object with the ``redis.Redis``
            interface (useful for testing, e.g. fakeredis). Clients must
            use ``decode_responses=False`` (the default).
        :param str offload_folder: directory for offloaded value files
            (default None, a temporary directory is created)
        :param str prefix: namespace for all Redis keys used by this cache
            (default ``'redisk'``); use distinct prefixes to share one
            Redis/Kvrocks instance between caches
        :param str cache_key_prefix: explicit prefix for individual cache
            entry keys in Redis (default None, uses ``{prefix}:cache:``)
        :param float default_ttl: default TTL in seconds for new entries
            when ``expire`` is not given (default None, uses MAX_TTL_SECS)
        :param disk: Disk type or subclass for serialization
        :param settings: any of DEFAULT_SETTINGS (``statistics``,
            ``eviction_policy``, ``size_limit``, ``cull_limit``) plus
            ``disk_``-prefixed arguments for the Disk instance

        """
        # Before cache_key_prefix was added, the fourth positional argument
        # was the Disk subclass. A type cannot also be a valid entry prefix.
        if isinstance(cache_key_prefix, type) and issubclass(cache_key_prefix, Disk):
            if disk is not Disk:
                raise ValueError('disk specified twice')
            disk, cache_key_prefix = cache_key_prefix, None
        if not isinstance(disk, type) or not issubclass(disk, Disk):
            raise ValueError('disk must subclass redisk.Disk')

        if cache_key_prefix is None:
            cache_key_prefix = prefix + ':cache:'
        if isinstance(cache_key_prefix, str):
            cache_key_prefix = cache_key_prefix.encode('utf-8')
        if not isinstance(cache_key_prefix, bytes) or not cache_key_prefix:
            raise ValueError('cache_key_prefix must be a non-empty str or bytes')

        self._set_get = True
        self._prefix = prefix
        self._key_prefix = cache_key_prefix
        # Redis SCAN MATCH uses glob syntax, including backslash escapes.
        self._key_pattern = re.sub(rb'([*?\[\]\\])', rb'\\\1', cache_key_prefix) + b'*'
        self._meta_key = (prefix + ':meta').encode('utf-8')
        self._index_key = (prefix + ':index').encode('utf-8')
        self._files_key = (prefix + ':files').encode('utf-8')

        if default_ttl is None:
            self._default_ttl = MAX_TTL_SECS
        else:
            self._default_ttl = min(default_ttl, MAX_TTL_SECS)

        unknown = {
            key for key in settings
            if key not in DEFAULT_SETTINGS and not key.startswith('disk_')
        }
        if unknown:
            raise ValueError('unknown settings: %s' % sorted(unknown))

        self._settings = DEFAULT_SETTINGS | settings
        self.statistics = self._settings['statistics']
        self.eviction_policy = self._settings['eviction_policy']
        self.size_limit = self._settings['size_limit']
        self.cull_limit = self._settings['cull_limit']
        if self.eviction_policy not in EVICTION_POLICY:
            raise ValueError(
                'eviction_policy must be one of %r' % (EVICTION_POLICY,)
            )

        if offload_folder is None:
            offload_folder = tempfile.mkdtemp(prefix='redisk-')
        directory = op.expandvars(op.expanduser(str(offload_folder)))
        self._directory = op.realpath(directory)
        os.makedirs(self._directory, mode=0o755, exist_ok=True)
        disk_settings = {
            key[5:]: value
            for key, value in self._settings.items()
            if key.startswith('disk_')
        }
        self._disk = disk(self._directory, **disk_settings)

        # Only URL-created clients belong to the cache.
        if isinstance(redis_conn_url, str):
            self._redis_url = redis_conn_url
            self._redis = redis.Redis.from_url(redis_conn_url)
        else:
            self._redis_url = None
            self._redis = redis_conn_url
        pool = getattr(self._redis, 'connection_pool', None)
        options = getattr(pool, 'connection_kwargs', {})
        if isinstance(options, dict) and options.get('decode_responses'):
            self.close()
            raise ValueError('Redis clients must use decode_responses=False')

    @property
    def directory(self):
        """Cache directory for offloaded files."""
        return self._directory

    @property
    def offload_folder(self):
        """Alias for :attr:`directory`."""
        return self._directory

    @property
    def prefix(self):
        """Namespace prefix for Redis keys."""
        return self._prefix

    @property
    def cache_key_prefix(self):
        """Prefix for individual cache entry keys in Redis."""
        return self._key_prefix

    @property
    def default_ttl(self):
        """Default TTL in seconds for new entries when expire is not given."""
        return self._default_ttl

    @property
    def disk(self):
        """Disk used for serialization."""
        return self._disk

    @property
    def disk_min_file_size(self):
        """Minimum size in bytes for value file offload."""
        return self._disk.min_file_size

    def _rkey(self, key):
        """Compute the Redis key for a Python cache key."""
        db_key, raw = self._disk.put(key)
        return self._key_prefix + _encode_key(db_key, raw)

    def _is_entry_key(self, rkey):
        """Do not trust a glob match or a stale index member on its own."""
        return (
            rkey.startswith(self._key_prefix)
            and rkey not in (self._meta_key, self._index_key, self._files_key)
            and rkey.startswith((b'b', b's', b'i', b'f', b'm'), len(self._key_prefix))
        )

    def _scan_keys(self):
        for rkey in self._redis.scan_iter(match=self._key_pattern, count=_BATCH_SIZE):
            if self._is_entry_key(rkey):
                yield rkey

    def _maintenance_records(self, *, include_index=False):
        """Finish SCAN before mutating the keyspace and ignore duplicates.

        Snapshot only keys, not their potentially large values. Include
        indexed keys for jobs that also reclaim expired entries.
        """
        keys = dict.fromkeys(self._scan_keys())
        if include_index:
            for rkey in self._redis.zrange(self._index_key, 0, -1):
                if self._is_entry_key(rkey):
                    keys[rkey] = None
                else:
                    self._redis.zrem(self._index_key, rkey)
        for rkey, data, _ in self._read_many(keys):
            yield rkey, self._unpack(data) if data is not None else None

    def _read_many(self, keys, *, with_ttl=False):
        """Fetch small batches without MULTI/EXEC or a round trip per entry."""
        for batch in _batches(keys):
            with self._redis.pipeline(transaction=False) as pipe:
                for rkey in batch:
                    pipe.get(rkey)
                    if with_ttl:
                        pipe.pttl(rkey)
                replies = iter(pipe.execute())
            for rkey in batch:
                data = next(replies)
                yield rkey, data, next(replies) if with_ttl else None

    @staticmethod
    def _pack(record):
        return _dumps(list(record))

    @staticmethod
    def _unpack(data):
        return _Record(*_loads(data))

    def _meta_incr(self, field, delta=1):
        self._redis.hincrby(self._meta_key, field, delta)

    def _meta_get(self, field):
        value = self._redis.hget(self._meta_key, field)
        return 0 if value is None else int(value)

    def _ttl_ms(self, expire):
        """Use the same positive millisecond TTL for Redis and the record."""
        seconds = self._default_ttl if expire is None else min(expire, MAX_TTL_SECS)
        return max(1, int(seconds * 1000))

    def _remaining_ttl_ms(self, rkey):
        """Return None for a vanished key. Bound legacy persistent entries."""
        ttl = self._redis.pttl(rkey)
        if ttl == -2:
            return None
        if ttl == -1:
            return self._ttl_ms(None)
        return max(1, min(ttl, MAX_TTL_SECS * 1000))

    def _get_record(self, rkey):
        data = self._redis.get(rkey)
        return self._unpack(data) if data is not None else None

    def _replace(self, rkey, data, ttl):
        """Return the exact value replaced by SET GET when supported."""
        if self._set_get:
            try:
                return self._redis.set(rkey, data, px=ttl, get=True)
            except redis.ResponseError as exc:
                if 'syntax error' not in str(exc).lower():
                    raise
                # Older servers reject the GET option. Remember that for
                # subsequent writes, without swallowing other server errors.
                self._set_get = False
        previous = self._redis.get(rkey)
        self._redis.set(rkey, data, px=ttl)
        return previous

    def _store(self, key, rkey, value, ttl, *, read=False, tag=None, old=None, nx=False):
        """Publish a value, retaining its file only if SET takes ownership.

        A missing ttl means update an existing counter with its remaining
        lifetime. Check that lifetime after any slow file I/O and use XX
        so a key that expired in the meantime cannot be revived.
        """
        size, mode, filename, db_value = self._disk.store(value, read, key=key)
        published = False
        try:
            update = ttl is None
            if update:
                ttl = self._remaining_ttl_ms(rkey)
                if ttl is None:
                    return False

            now = time.time()
            record = _Record(now, now + ttl / 1000, tag, size, mode, filename, db_value)
            data = self._pack(record)
            try:
                if nx or update:
                    published = self._redis.set(rkey, data, px=ttl, nx=nx, xx=update)
                else:
                    previous = self._replace(rkey, data, ttl)
                    published = True
                    if previous is not None:
                        # A corrupt envelope can still have a valid reference
                        # in the file hash, just like an expired entry.
                        with suppress(ValueError, TypeError):
                            old = self._unpack(previous)
            except (redis.ConnectionError, redis.TimeoutError):
                # A lost reply is ambiguous. If Redis is still unavailable,
                # leave a possible orphan for check() rather than break a hit.
                if filename is not None:
                    published = True
                    with suppress(redis.RedisError, ValueError, TypeError):
                        current = self._get_record(rkey)
                        published = current is not None and current.filename == filename
                raise
        finally:
            if not published and filename is not None:
                self._disk.remove(filename)

        if not published:
            return False

        # After SET succeeds, bookkeeping failures must never remove the
        # published file. check(fix=True) can reconcile the index and totals.
        self._index_record(rkey, record, old)
        self._cull(self.cull_limit)
        return True

    def _file_info(self, rkey):
        """Look up an offload even after Redis has expired the entry."""
        data = self._redis.hget(self._files_key, rkey)
        return _loads(data) if data is not None else (None, 0)

    def _index_record(self, rkey, record, old):
        old_name, old_size = (old.filename, old.size) if old else (None, 0)
        if old_name is not None:
            self._disk.remove(old_name)

        if self._redis.zadd(self._index_key, {rkey: record.store_time}):
            self._meta_incr('count')
            # A previous SET might not have reached its indexing step yet.
            old_size = 0
        elif old is None:
            # A TTL-expired entry still occupied the slot. Recover its file
            # reference before publishing the replacement in the file hash.
            old_name, old_size = self._file_info(rkey)
            if old_name is not None:
                current = self._get_record(rkey)
                if current is not None and current.filename == old_name:
                    # A later write has already published its file metadata.
                    # Never mistake that file for an expired predecessor.
                    self._redis.zadd(self._index_key, {rkey: current.store_time})
                    return
                self._disk.remove(old_name)

        if record.filename is not None:
            data = _dumps([record.filename, record.size])
            self._redis.hset(self._files_key, rkey, data)
        elif old_name is not None:
            self._redis.hdel(self._files_key, rkey)
        if record.size != old_size:
            self._meta_incr('size', record.size - old_size)

    def _release(self, count, files):
        """Reconcile a batch of removed index slots and their offloads."""
        if not files:
            if count:
                self._meta_incr('count', -count)
            return 0

        size = sum(size for _, size in files.values())
        try:
            with self._redis.pipeline(transaction=False) as pipe:
                pipe.hdel(self._files_key, *files)
                if count:
                    pipe.hincrby(self._meta_key, 'count', -count)
                if size:
                    pipe.hincrby(self._meta_key, 'size', -size)
                pipe.execute()
        finally:
            for filename, _ in files.values():
                self._disk.remove(filename)
        return size

    def _purge_stale(self, keys):
        """Recheck expired keys and release only the slots we actually removed."""
        if not keys:
            return 0, 0

        with self._redis.pipeline(transaction=False) as pipe:
            for rkey in keys:
                pipe.hget(self._files_key, rkey)
                pipe.exists(rkey)
            results = iter(pipe.execute())

        candidates = {}
        for rkey in keys:
            data, exists = next(results), next(results)
            if not exists:
                candidates[rkey] = data
        if not candidates:
            return 0, 0

        with self._redis.pipeline(transaction=False) as pipe:
            for rkey in candidates:
                pipe.zrem(self._index_key, rkey)
            removed = pipe.execute()

        files = {
            rkey: _loads(candidates[rkey])
            for rkey, deleted in zip(candidates, removed)
            if deleted and candidates[rkey] is not None
        }
        count = sum(removed)
        return count, self._release(count, files)

    def _delete_records(self, records):
        """Remove a batch, keeping per-entry DEL results for racing callers."""
        if not records:
            return 0
        if len(records) == 1:
            deleted = [self._redis.delete(next(iter(records)))]
        else:
            with self._redis.pipeline(transaction=False) as pipe:
                for rkey in records:
                    pipe.delete(rkey)
                deleted = pipe.execute()

        keys = [rkey for rkey, ok in zip(records, deleted) if ok]
        if keys:
            removed = self._redis.zrem(self._index_key, *keys)
            files = {
                key: (records[key].filename, records[key].size)
                for key in keys if records[key].filename is not None
            }
            self._release(removed, files)
        return len(keys)

    def _delete_record(self, rkey, record):
        return bool(self._delete_records({rkey: record}))

    def _remove_matching(self, matches, *, purge_stale=False):
        """Return separate totals for deleted entries and stale index slots."""
        deleted = purged = 0
        records = self._maintenance_records(include_index=purge_stale)
        for batch in _batches(records):
            if purge_stale:
                stale = [key for key, record in batch if record is None]
                removed, _ = self._purge_stale(stale)
                purged += removed
            deleted += self._delete_records({
                key: record for key, record in batch
                if record is not None and matches(record)
            })
        return deleted, purged

    def set(self, key, value, expire=None, read=False, tag=None):
        """Set `key` and `value` item in cache.

        When `read` is `True`, `value` should be a file-like object opened
        for reading in binary mode.

        :param key: key for item
        :param value: value for item
        :param float expire: seconds until item expires
            (default None, uses the cache's ``default_ttl``; clamped to MAX_TTL_SECS)
        :param bool read: read value as bytes from file (default False)
        :param tag: value to associate with key (default None)
        :return: True if item was set

        """
        return self._store(
            key, self._rkey(key), value, self._ttl_ms(expire), read=read, tag=tag
        )

    def __setitem__(self, key, value):
        """Set corresponding `value` for `key` in cache.

        :param key: key for item
        :param value: value for item

        """
        self.set(key, value)

    def _cull(self, limit):
        """Free only the excess disk bytes, in store-time order."""
        if self.eviction_policy == 'none' or (limit is not None and limit <= 0):
            return 0

        excess = self.volume() - self.size_limit
        count = offset = 0
        while excess > 0:
            members = self._redis.zrange(self._index_key, offset, offset + _BATCH_SIZE - 1)
            if not members:
                break
            for rkey in members:
                if not self._is_entry_key(rkey):
                    self._redis.zrem(self._index_key, rkey)
                    continue
                record = self._get_record(rkey)
                if record is None:
                    _, freed = self._purge_stale([rkey])
                    excess -= freed
                    if excess <= 0:
                        return count
                elif not record.size:
                    # Inline entries cannot release disk space. Only retained
                    # members advance the offset in the shrinking sorted set.
                    offset += 1
                elif self._delete_record(rkey, record):
                    count += 1
                    excess -= record.size
                    if excess <= 0 or count == limit:
                        return count
        return count

    def touch(self, key, expire=None):
        """Touch `key` in cache and update `expire` time.

        :param key: key for item
        :param float expire: seconds until item expires
            (default None, uses the cache's ``default_ttl``; clamped to MAX_TTL_SECS)
        :return: True if key was touched

        """
        rkey = self._rkey(key)
        record = self._get_record(rkey)
        if record is None:
            return False
        if expire is not None and expire <= 0:
            return self._delete_record(rkey, record)

        ttl = self._ttl_ms(expire)
        record = record._replace(expire_time=time.time() + ttl / 1000)
        return bool(self._redis.set(rkey, self._pack(record), px=ttl, xx=True))

    def add(self, key, value, expire=None, read=False, tag=None):
        """Add `key` and `value` item to cache.

        Similar to `set`, but only add to cache if key not present.

        Operation is atomic (uses ``SET ... NX``). Only one concurrent add
        operation for a given key will succeed.

        When `read` is `True`, `value` should be a file-like object opened
        for reading in binary mode.

        :param key: key for item
        :param value: value for item
        :param float expire: seconds until the key expires
            (default None, uses the cache default, capped at MAX_TTL_SECS)
        :param bool read: read value as bytes from file (default False)
        :param tag: value to associate with key (default None)
        :return: True if item was added

        """
        return self._store(
            key, self._rkey(key), value, self._ttl_ms(expire),
            read=read, tag=tag, nx=True,
        )

    def incr(self, key, delta=1, default=0):
        """Increment value by delta for item with key.

        If key is missing and default is None then raise KeyError. Else if
        key is missing and default is not None then use default for value.

        Unlike diskcache, this operation is NOT atomic: it is implemented as
        a GET followed by a SET (Lua scripts are intentionally not used).
        Concurrent increments of the same key may lose updates.

        :param key: key for item
        :param int delta: amount to increment (default 1)
        :param int default: value if key is missing (default 0)
        :return: new value for item
        :raises KeyError: if key is not found and default is None

        """
        rkey = self._rkey(key)
        old = self._get_record(rkey)
        if old is not None:
            value = self._disk.fetch(old.mode, old.filename, old.value, False) + delta
            if self._store(key, rkey, value, None, tag=old.tag, old=old):
                return value

        if default is None:
            raise KeyError(key)
        value = default + delta
        self._store(key, rkey, value, self._ttl_ms(None))
        return value

    def decr(self, key, delta=1, default=0):
        """Decrement value by delta for item with key.

        If key is missing and default is None then raise KeyError. Else if
        key is missing and default is not None then use default for value.

        Unlike diskcache, this operation is NOT atomic (see :meth:`incr`).

        Unlike Memcached, negative values are supported. Value may be
        decremented below zero.

        :param key: key for item
        :param int delta: amount to decrement (default 1)
        :param int default: value if key is missing (default 0)
        :return: new value for item
        :raises KeyError: if key is not found and default is None

        """
        return self.incr(key, -delta, default)

    def _fetch(self, record, read=False):
        if record is not None:
            try:
                return self._disk.fetch(record.mode, record.filename, record.value, read)
            except OSError:
                # A reader may race with deletion of the value file.
                pass
        return ENOVAL

    @staticmethod
    def _result(value, record, default, expire_time, tag):
        """Format optional metadata consistently for get and pop, including misses."""
        if value is ENOVAL:
            value, record = default, None
        if not (expire_time or tag):
            return value
        expires = record.expire_time if record is not None else None
        label = record.tag if record is not None else None
        if expire_time and tag:
            return value, expires, label
        return value, expires if expire_time else label

    def get(self, key, default=None, read=False, expire_time=False, tag=False):
        """Retrieve value from cache. If `key` is missing, return `default`.

        Reads use a single Redis GET and never refresh TTLs. Enabling
        statistics adds one hit or miss counter increment.

        :param key: key for item
        :param default: value to return if key is missing (default None)
        :param bool read: if True, return file handle to value
            (default False)
        :param bool expire_time: if True, return expire_time in tuple
            (default False)
        :param bool tag: if True, return tag in tuple (default False)
        :return: value for item or default if key not found

        """
        record = self._get_record(self._rkey(key))
        value = self._fetch(record, read)
        if self.statistics:
            self._meta_incr('misses' if value is ENOVAL else 'hits')
        return self._result(value, record, default, expire_time, tag)

    def __getitem__(self, key):
        """Return corresponding value for `key` from cache.

        :param key: key matching item
        :return: corresponding value
        :raises KeyError: if key is not found

        """
        value = self.get(key, default=ENOVAL)
        if value is ENOVAL:
            raise KeyError(key)
        return value

    def read(self, key):
        """Return file handle value corresponding to `key` from cache.

        :param key: key matching item
        :return: file open for reading in binary mode
        :raises KeyError: if key is not found

        """
        handle = self.get(key, default=ENOVAL, read=True)
        if handle is ENOVAL:
            raise KeyError(key)
        return handle

    def __contains__(self, key):
        """Return `True` if `key` matching item is found in cache.

        :param key: key matching item
        :return: True if key matching item

        """
        return bool(self._redis.exists(self._rkey(key)))

    def pop(self, key, default=None, expire_time=False, tag=False):
        """Remove corresponding item for `key` from cache and return value.

        If `key` is missing, return `default`.

        Unlike diskcache, this operation is NOT atomic: it is implemented as
        a GET followed by a DEL (Lua scripts are intentionally not used).

        :param key: key for item
        :param default: value to return if key is missing (default None)
        :param bool expire_time: if True, return expire_time in tuple
            (default False)
        :param bool tag: if True, return tag in tuple (default False)
        :return: value for item or default if key not found

        """
        rkey = self._rkey(key)
        record = self._get_record(rkey)
        value = self._fetch(record)
        if record is not None and not self._delete_record(rkey, record):
            value = ENOVAL
        return self._result(value, record, default, expire_time, tag)

    def __delitem__(self, key):
        """Delete corresponding item for `key` from cache.

        :param key: key matching item
        :raises KeyError: if key is not found

        """
        if not self.delete(key):
            raise KeyError(key)

    def delete(self, key):
        """Delete corresponding item for `key` from cache.

        Missing keys are ignored.

        :param key: key matching item
        :return: True if item was deleted

        """
        rkey = self._rkey(key)
        record = self._get_record(rkey)
        return record is not None and self._delete_record(rkey, record)

    def memoize(self, name=None, typed=False, expire=None, tag=None, ignore=()):
        """Memoizing cache decorator.

        Decorator to wrap callable with memoizing function using cache.
        Repeated calls with the same arguments will lookup result in cache
        and avoid function evaluation.

        If name is set to None (default), the callable name will be
        determined automatically.

        When expire is set to zero, function results will not be set in the
        cache. Cache lookups still occur, however.

        If typed is set to True, function arguments of different types will
        be cached separately. For example, f(3) and f(3.0) will be treated
        as distinct calls with distinct results.

        The original underlying function is accessible through the
        __wrapped__ attribute. An additional `__cache_key__` attribute can
        be used to generate the cache key used for the given arguments.

        :param str name: name given for callable (default None, automatic)
        :param bool typed: cache different types separately (default False)
        :param float expire: seconds until arguments expire
            (default None, uses the cache default, capped at MAX_TTL_SECS)
        :param str tag: text to associate with arguments (default None)
        :param set ignore: positional or keyword args to ignore (default ())
        :return: callable decorator

        """
        if callable(name):
            raise TypeError('name cannot be callable')

        def decorator(func):
            """Decorator created by memoize() for callable `func`."""
            base = (full_name(func),) if name is None else (name,)

            @ft.wraps(func)
            def wrapper(*args, **kwargs):
                """Wrapper for callable to cache arguments and values."""
                key = wrapper.__cache_key__(*args, **kwargs)
                result = self.get(key, default=ENOVAL)

                if result is ENOVAL:
                    result = func(*args, **kwargs)
                    if expire is None or expire > 0:
                        self.set(key, result, expire, tag=tag)

                return result

            def __cache_key__(*args, **kwargs):
                """Make key for cache given function arguments."""
                return args_to_key(base, args, kwargs, typed, ignore)

            wrapper.__cache_key__ = __cache_key__
            return wrapper

        return decorator

    def _check_record(self, rkey, data, ttl, fix):
        """Inspect one envelope and its file without fetching the value."""
        if data is None or ttl == -2:
            return None

        try:
            record = self._unpack(data)
            if not math.isfinite(record.store_time):
                raise ValueError('invalid store time')
            if record.expire_time is not None and not math.isfinite(record.expire_time):
                raise ValueError('invalid expiry time')
            if not isinstance(record.size, int) or record.size < 0:
                raise ValueError('invalid size')
            size = 0
            if record.filename is not None:
                size = op.getsize(self._disk._path(record.filename))
        except (ValueError, TypeError, OSError) as exc:
            if isinstance(exc, OSError) and exc.errno not in (
                None, errno.ENOENT, errno.ENOTDIR
            ):
                # A transient filesystem error is not evidence of a bad entry.
                raise
            warnings.warn('invalid cache record %r: %s' % (rkey, exc))
            if fix:
                self._redis.delete(rkey)
            return None

        if record.size != size:
            warnings.warn('wrong file size for %r: %d != %d' % (rkey, size, record.size))

        invalid_ttl = ttl == -1 or ttl > MAX_TTL_SECS * 1000 or record.expire_time is None
        if invalid_ttl:
            warnings.warn('missing or invalid expiry for %r' % rkey)

        if fix and (invalid_ttl or record.size != size):
            if ttl == -1:
                # Preserve the original deadline when only the Redis TTL was lost.
                remaining = None
                if record.expire_time is not None:
                    remaining = record.expire_time - time.time()
                    if remaining <= 0:
                        self._redis.delete(rkey)
                        return None
                ttl = self._ttl_ms(remaining)
            else:
                ttl = self._remaining_ttl_ms(rkey)
                if ttl is None:
                    return None

            record = record._replace(size=size, expire_time=time.time() + ttl / 1000)
            if not self._redis.set(rkey, self._pack(record), px=ttl, xx=True):
                return None

        return record

    def check(self, fix=False):
        """Check Redis records, the store-time index, counters and files.

        Returns a list of warnings. Only `fix=True` changes data. Run repair
        with writers stopped and a dedicated directory for this namespace.
        """
        with warnings.catch_warnings(record=True) as issues:
            warnings.simplefilter('always')
            scores = dict(self._redis.zrange(self._index_key, 0, -1, withscores=True))
            files = self._redis.hgetall(self._files_key)
            filenames = set()
            count = size = 0

            keys = dict.fromkeys(self._scan_keys())
            for rkey, data, ttl in self._read_many(keys, with_ttl=True):
                record = self._check_record(rkey, data, ttl, fix)
                if record is None:
                    continue

                count += 1
                size += record.size
                if scores.pop(rkey, None) != record.store_time:
                    warnings.warn('wrong or missing index score: %r' % rkey)
                    if fix:
                        self._redis.zadd(self._index_key, {rkey: record.store_time})
                if record.filename is not None:
                    filenames.add(record.filename)
                    expected = _dumps([record.filename, record.size])
                    if files.pop(rkey, None) != expected:
                        warnings.warn('wrong or missing file reference: %r' % rkey)
                        if fix:
                            self._redis.hset(self._files_key, rkey, expected)

            for rkey in scores:
                warnings.warn('stale index member: %r' % rkey)
                if fix:
                    self._redis.zrem(self._index_key, rkey)
            for rkey in files:
                warnings.warn('stale file reference: %r' % rkey)
                if fix:
                    self._redis.hdel(self._files_key, rkey)

            for field, expected in (('count', count), ('size', size)):
                try:
                    actual = self._meta_get(field)
                except ValueError:
                    actual = None
                if actual != expected:
                    warnings.warn('wrong %s: %r != %d' % (field, actual, expected))
                    if fix:
                        self._redis.hset(self._meta_key, field, expected)

            self._disk._check_files(filenames, fix)
            return issues

    def evict(self, tag):
        """Remove items with matching `tag` from cache.

        Removing items is an iterative process: all entries are scanned and
        matching items are removed.

        :param str tag: tag identifying items
        :return: count of items removed

        """
        deleted, _ = self._remove_matching(lambda record: record.tag == tag)
        return deleted

    def expire(self, now=None):
        """Remove expired items from cache and reconcile the index.

        Expiry is normally enforced by the server-side Redis TTL. This
        method removes records whose expire time has passed but which still
        exist (for example due to clock skew), and purges stale store-time
        index members left behind by TTL-expired keys.

        :param float now: current time (default None, ``time.time()`` used)
        :return: count of items removed

        """
        if now is None:
            now = time.time()

        def expired(record):
            return record.expire_time is not None and record.expire_time <= now

        deleted, purged = self._remove_matching(expired, purge_stale=True)
        return deleted + purged

    def cull(self):
        """Cull items from cache until volume is less than size limit.

        Expired items are removed first, then items are evicted oldest
        stored first (unless the eviction policy is 'none').

        :return: count of items removed

        """
        return self.expire() + self._cull(None)

    def clear(self):
        """Remove all items from cache.

        Removing items is an iterative process. In each iteration, a subset
        of items is removed. Concurrent writes may occur between iterations.

        :return: count of items removed

        """
        deleted, _ = self._remove_matching(lambda record: True, purge_stale=True)
        return deleted

    def iterkeys(self):
        """Iterate cache keys.

        Unlike diskcache, keys are yielded in arbitrary (Redis SCAN) order,
        not sorted order.

        :return: iterator of cache keys

        """
        for rkey in self._scan_keys():
            encoded = rkey[len(self._key_prefix) :]
            db_key, raw = _decode_key(encoded)
            yield self._disk.get(db_key, raw)

    def __iter__(self):
        """Iterate keys in cache, in arbitrary order."""
        return self.iterkeys()

    def __reversed__(self):
        """Reverse iterate keys in cache, in arbitrary order."""
        return reversed(list(self.iterkeys()))

    def stats(self, enable=True, reset=False):
        """Return cache statistics hits and misses.

        Statistics are collected only while enabled (default disabled), so
        that reads stay a single GET.

        :param bool enable: enable collecting statistics (default True)
        :param bool reset: reset hits and misses to 0 (default False)
        :return: (hits, misses)

        """
        hits = self._meta_get('hits')
        misses = self._meta_get('misses')

        if reset:
            self._redis.hset(
                self._meta_key, mapping={'hits': 0, 'misses': 0}
            )

        self.statistics = 1 if enable else 0

        return (hits, misses)

    def volume(self):
        """Return estimated total size of offloaded value files on disk.

        Unlike diskcache, this only counts offloaded value files; small
        values live in Redis and are not counted.

        :return: size in bytes

        """
        return self._meta_get('size')

    def close(self):
        """Close the Redis connection.

        Only closes the client when it was created by the cache from a
        connection URL; a client passed in by the caller is left open.

        """
        if self._redis_url is not None:
            self._redis.close()

    def __enter__(self):
        return self

    def __exit__(self, *exception):
        self.close()

    def __len__(self):
        """Count of items in cache, including possibly-expired items.

        The count is a bookkeeping counter; entries that expire via Redis
        TTL decrement it only when purged by :meth:`expire`, :meth:`cull`,
        or :meth:`check` with ``fix=True``.

        """
        return self._meta_get('count')

    def __getstate__(self):
        if self._redis_url is None:
            raise TypeError(
                'cannot pickle a cache created from a client object;'
                ' construct it with a Redis connection URL instead'
            )
        return (
            self._redis_url,
            self._directory,
            self._prefix,
            type(self._disk),
            dict(
                self._settings,
                cache_key_prefix=self._key_prefix,
                default_ttl=self._default_ttl,
            ),
        )

    def __setstate__(self, state):
        redis_url, directory, prefix, disk, settings = state
        self.__init__(
            redis_url,
            directory,
            prefix=prefix,
            disk=disk,
            **settings,
        )
