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

import functools as ft
import os
import os.path as op
import re
import tempfile
import time
import warnings
from collections import namedtuple

import redis

from ._codec import _decode_key, _dumps, _encode_key, _loads, full_name
from .disk import ENOVAL, Disk

# Preserve imports and pickles referring to the original redisk.core names.
from .disk import UNKNOWN as UNKNOWN
from .disk import Constant as Constant
from .disk import JSONDisk as JSONDisk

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


class UnknownFileWarning(UserWarning):
    """Warning used by Cache.check for unknown files."""


class EmptyDirWarning(UserWarning):
    """Warning used by Cache.check for empty directories."""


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

        self._prefix = prefix
        self._key_prefix = cache_key_prefix
        # Redis SCAN MATCH uses glob syntax, including backslash escapes.
        self._key_pattern = re.sub(rb'([*?\[\]\\])', rb'\\\1', cache_key_prefix) + b'*'
        self._meta_key = (prefix + ':meta').encode('utf-8')
        self._index_key = (prefix + ':index').encode('utf-8')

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
            and rkey not in (self._meta_key, self._index_key)
            and rkey.startswith((b'b', b's', b'i', b'f', b'm'), len(self._key_prefix))
        )

    def _scan_keys(self):
        for rkey in self._redis.scan_iter(match=self._key_pattern, count=100):
            if self._is_entry_key(rkey):
                yield rkey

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

    def _effective_expire(self, expire):
        """Effective TTL in seconds: default_ttl by default, clamped to MAX_TTL_SECS."""
        if expire is None:
            return self._default_ttl
        return min(expire, MAX_TTL_SECS)

    @staticmethod
    def _set_kwargs(expire):
        """Redis SET keyword arguments for the given expiry in seconds."""
        return {'px': max(1, int(expire * 1000))}

    def _delete_record(self, rkey, record):
        """Delete Redis key, index member, counters, and value file."""
        self._redis.delete(rkey)
        self._redis.zrem(self._index_key, rkey)
        self._meta_incr('count', -1)
        self._meta_incr('size', -record.size)
        if record.filename is not None:
            self._disk.remove(record.filename)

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
        now = time.time()
        rkey = self._rkey(key)
        expire = self._effective_expire(expire)
        expire_time = now + expire
        size, mode, filename, db_value = self._disk.store(value, read, key=key)
        record = self._pack(
            _Record(now, expire_time, tag, size, mode, filename, db_value)
        )

        try:
            old_data = self._redis.get(rkey)
            self._redis.set(rkey, record, **self._set_kwargs(expire))
            self._redis.zadd(self._index_key, {rkey: now})
        except BaseException:
            # Do not leak the freshly written value file on failure.
            if filename is not None:
                self._disk.remove(filename)
            raise

        if old_data is None:
            self._meta_incr('count', 1)
            self._meta_incr('size', size)
        else:
            old = self._unpack(old_data)
            self._meta_incr('size', size - old.size)
            if old.filename is not None:
                self._disk.remove(old.filename)

        self._cull(now)

        return True

    def __setitem__(self, key, value):
        """Set corresponding `value` for `key` in cache.

        :param key: key for item
        :param value: value for item

        """
        self.set(key, value)

    def _cull(self, now):
        """Evict oldest items when over the size limit (called on writes)."""
        cull_limit = self.cull_limit

        if cull_limit == 0 or self.eviction_policy == 'none':
            return

        if self.volume() <= self.size_limit:
            return

        self._evict_oldest(cull_limit)

    def _evict_oldest(self, limit):
        """Evict up to `limit` items, oldest stored first.

        Stale index members (whose Redis key has expired) are removed from
        the index but do not count towards `limit`.

        :return: count of items evicted

        """
        count = 0

        while count < limit:
            members = self._redis.zrange(self._index_key, 0, limit - count - 1)

            if not members:
                break

            for rkey in members:
                self._redis.zrem(self._index_key, rkey)
                if not self._is_entry_key(rkey):
                    continue
                data = self._redis.get(rkey)

                if data is None:
                    # Key expired via Redis TTL; clean the stale index
                    # member and reconcile the count counter.
                    self._meta_incr('count', -1)
                    continue

                self._delete_record(rkey, self._unpack(data))
                count += 1

        return count

    def touch(self, key, expire=None):
        """Touch `key` in cache and update `expire` time.

        :param key: key for item
        :param float expire: seconds until item expires
            (default None, uses the cache's ``default_ttl``; clamped to MAX_TTL_SECS)
        :return: True if key was touched

        """
        now = time.time()
        rkey = self._rkey(key)
        data = self._redis.get(rkey)

        if data is None:
            return False

        record = self._unpack(data)

        if expire is not None and expire <= 0:
            # Consistent with diskcache semantics, an immediate expiry.
            self._delete_record(rkey, record)
            return True

        expire = self._effective_expire(expire)
        expire_time = now + expire
        record = record._replace(expire_time=expire_time)
        self._redis.set(rkey, self._pack(record), **self._set_kwargs(expire))

        return True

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
            (default None, MAX_TTL_SECS; clamped to MAX_TTL_SECS)
        :param bool read: read value as bytes from file (default False)
        :param tag: value to associate with key (default None)
        :return: True if item was added

        """
        now = time.time()
        rkey = self._rkey(key)
        expire = self._effective_expire(expire)
        expire_time = now + expire
        size, mode, filename, db_value = self._disk.store(value, read, key=key)
        record = self._pack(
            _Record(now, expire_time, tag, size, mode, filename, db_value)
        )

        kwargs = self._set_kwargs(expire)
        kwargs['nx'] = True

        try:
            added = self._redis.set(rkey, record, **kwargs)
        except BaseException:
            if filename is not None:
                self._disk.remove(filename)
            raise

        if not added:
            # Key already present; discard the freshly written value file.
            if filename is not None:
                self._disk.remove(filename)
            return False

        self._redis.zadd(self._index_key, {rkey: now})
        self._meta_incr('count', 1)
        self._meta_incr('size', size)

        self._cull(now)

        return True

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
        now = time.time()
        rkey = self._rkey(key)
        data = self._redis.get(rkey)

        if data is None:
            if default is None:
                raise KeyError(key)

            value = default + delta
            size, mode, filename, db_value = self._disk.store(
                value, False, key=key
            )
            record = self._pack(
                _Record(
                    now, now + self._default_ttl, None, size, mode, filename, db_value
                )
            )
            self._redis.set(rkey, record, px=self._default_ttl * 1000)
            self._redis.zadd(self._index_key, {rkey: now})
            self._meta_incr('count', 1)
            self._meta_incr('size', size)
            self._cull(now)
            return value

        old = self._unpack(data)
        pttl = self._redis.pttl(rkey)

        value = self._disk.fetch(old.mode, old.filename, old.value, False)
        value += delta

        size, mode, filename, db_value = self._disk.store(value, False, key=key)
        expire_time = None if pttl <= 0 else now + pttl / 1000.0
        record = _Record(now, expire_time, old.tag, size, mode, filename, db_value)

        kwargs = {'px': pttl} if pttl > 0 else {}
        self._redis.set(rkey, self._pack(record), **kwargs)
        self._redis.zadd(self._index_key, {rkey: now})
        self._meta_incr('size', size - old.size)

        if old.filename is not None:
            self._disk.remove(old.filename)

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

    def get(self, key, default=None, read=False, expire_time=False, tag=False):
        """Retrieve value from cache. If `key` is missing, return `default`.

        Reads are a single Redis GET. Expiry is enforced by the server-side
        TTL; no TTL or access metadata is updated during reads.

        :param key: key for item
        :param default: value to return if key is missing (default None)
        :param bool read: if True, return file handle to value
            (default False)
        :param bool expire_time: if True, return expire_time in tuple
            (default False)
        :param bool tag: if True, return tag in tuple (default False)
        :return: value for item or default if key not found

        """
        rkey = self._rkey(key)

        if expire_time and tag:
            default = (default, None, None)
        elif expire_time or tag:
            default = (default, None)

        data = self._redis.get(rkey)

        if data is None:
            if self.statistics:
                self._meta_incr('misses')
            return default

        record = self._unpack(data)

        try:
            value = self._disk.fetch(
                record.mode, record.filename, record.value, read
            )
        except IOError:
            # Value file was deleted before we could retrieve result.
            if self.statistics:
                self._meta_incr('misses')
            return default

        if self.statistics:
            self._meta_incr('hits')

        if expire_time and tag:
            return (value, record.expire_time, record.tag)
        elif expire_time:
            return (value, record.expire_time)
        elif tag:
            return (value, record.tag)
        else:
            return value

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

        if expire_time and tag:
            default = default, None, None
        elif expire_time or tag:
            default = default, None

        data = self._redis.get(rkey)

        if data is None:
            return default

        record = self._unpack(data)

        self._redis.delete(rkey)
        self._redis.zrem(self._index_key, rkey)
        self._meta_incr('count', -1)
        self._meta_incr('size', -record.size)

        try:
            value = self._disk.fetch(
                record.mode, record.filename, record.value, False
            )
        except IOError:
            # Value file was deleted before we could retrieve result.
            return default
        finally:
            if record.filename is not None:
                self._disk.remove(record.filename)

        if expire_time and tag:
            return value, record.expire_time, record.tag
        elif expire_time:
            return value, record.expire_time
        elif tag:
            return value, record.tag
        else:
            return value

    def __delitem__(self, key):
        """Delete corresponding item for `key` from cache.

        :param key: key matching item
        :raises KeyError: if key is not found

        """
        rkey = self._rkey(key)
        data = self._redis.get(rkey)

        if data is None:
            raise KeyError(key)

        self._delete_record(rkey, self._unpack(data))

        return True

    def delete(self, key):
        """Delete corresponding item for `key` from cache.

        Missing keys are ignored.

        :param key: key matching item
        :return: True if item was deleted

        """
        # pylint: disable=unnecessary-dunder-call
        try:
            return self.__delitem__(key)
        except KeyError:
            return False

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
            (default None, MAX_TTL_SECS; clamped to MAX_TTL_SECS)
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

    def check(self, fix=False):
        """Check Redis records and file system consistency.

        Intended for use in testing and post-mortem error analysis. Also
        reconciles the bookkeeping counters (count and size) and the
        store-time index, which may drift when entries expire via Redis TTL
        or a write fails midway.

        :param bool fix: correct inconsistencies
        :return: list of warnings

        """
        # pylint: disable=too-many-branches
        with warnings.catch_warnings(record=True) as warns:
            filenames = set()
            count = 0
            size = 0

            for rkey in self._scan_keys():
                data = self._redis.get(rkey)

                if data is None:
                    continue

                record = self._unpack(data)

                if record.filename is not None:
                    try:
                        full_path = self._disk._path(record.filename)
                        real_size = op.getsize(full_path)
                    except (OSError, ValueError) as exc:
                        warnings.warn('file unavailable: %s' % exc)

                        if fix:
                            self._redis.delete(rkey)
                            self._redis.zrem(self._index_key, rkey)
                            continue

                    else:
                        if record.size != real_size:
                            message = 'wrong file size: %s, %d != %d'
                            args = full_path, real_size, record.size
                            warnings.warn(message % args)

                            if fix:
                                pttl = self._redis.pttl(rkey)
                                record = record._replace(size=real_size)
                                kwargs = {'px': pttl} if pttl > 0 else {}
                                self._redis.set(
                                    rkey, self._pack(record), **kwargs
                                )

                        filenames.add(full_path)

                count += 1
                size += record.size

            # Check file system against record filenames.

            for dirpath, _, files in os.walk(self._directory):
                paths = [op.join(dirpath, filename) for filename in files]
                error = set(paths) - filenames

                for full_path in error:
                    message = 'unknown file: %s' % full_path
                    warnings.warn(message, UnknownFileWarning)

                    if fix:
                        os.remove(full_path)

            # Check for empty directories (the root directory is exempt).

            for dirpath, dirs, files in os.walk(self._directory):
                if dirpath == self._directory:
                    continue

                if not (dirs or files):
                    message = 'empty directory: %s' % dirpath
                    warnings.warn(message, EmptyDirWarning)

                    if fix:
                        os.rmdir(dirpath)

            # Check counters against actual records.

            meta_count = self._meta_get('count')

            if meta_count != count:
                message = 'count != number of records; %d != %d'
                warnings.warn(message % (meta_count, count))

                if fix:
                    self._redis.hset(self._meta_key, 'count', count)

            meta_size = self._meta_get('size')

            if meta_size != size:
                message = 'size != sum of record sizes; %d != %d'
                warnings.warn(message % (meta_size, size))

                if fix:
                    self._redis.hset(self._meta_key, 'size', size)

            # Check the store-time index for stale members.

            for member in self._redis.zrange(self._index_key, 0, -1):
                if not self._is_entry_key(member) or not self._redis.exists(member):
                    warnings.warn('stale index member: %r' % member)

                    if fix:
                        self._redis.zrem(self._index_key, member)

            return warns

    def evict(self, tag):
        """Remove items with matching `tag` from cache.

        Removing items is an iterative process: all entries are scanned and
        matching items are removed.

        :param str tag: tag identifying items
        :return: count of items removed

        """
        count = 0

        for rkey in self._scan_keys():
            data = self._redis.get(rkey)

            if data is None:
                continue

            record = self._unpack(data)

            if record.tag == tag:
                self._delete_record(rkey, record)
                count += 1

        return count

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

        count = 0

        for rkey in self._scan_keys():
            data = self._redis.get(rkey)

            if data is None:
                continue

            record = self._unpack(data)

            if record.expire_time is not None and record.expire_time < now:
                self._delete_record(rkey, record)
                count += 1

        # Purge index members whose key expired via Redis TTL.

        for member in self._redis.zrange(self._index_key, 0, -1):
            if not self._is_entry_key(member):
                self._redis.zrem(self._index_key, member)
            elif not self._redis.exists(member):
                self._redis.zrem(self._index_key, member)
                self._meta_incr('count', -1)
                count += 1

        return count

    def cull(self):
        """Cull items from cache until volume is less than size limit.

        Expired items are removed first, then items are evicted oldest
        stored first (unless the eviction policy is 'none').

        :return: count of items removed

        """
        now = time.time()

        # Remove expired items.

        count = self.expire(now)

        # Remove items by policy.

        if self.eviction_policy == 'none':
            return count

        while self.volume() > self.size_limit:
            removed = self._evict_oldest(10)

            if removed == 0:
                break

            count += removed

        return count

    def clear(self):
        """Remove all items from cache.

        Removing items is an iterative process. In each iteration, a subset
        of items is removed. Concurrent writes may occur between iterations.

        :return: count of items removed

        """
        count = 0

        for rkey in self._scan_keys():
            data = self._redis.get(rkey)

            if data is not None:
                record = self._unpack(data)

                if record.filename is not None:
                    self._disk.remove(record.filename)

                count += 1

            self._redis.delete(rkey)
            self._redis.zrem(self._index_key, rkey)

        self._redis.hset(
            self._meta_key, mapping={'count': 0, 'size': 0}
        )

        return count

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
        return iter(list(self.iterkeys())[::-1])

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
