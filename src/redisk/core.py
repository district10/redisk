"""Cache API backed by Redis or Kvrocks and local files.

Derived from python-diskcache (diskcache/core.py) by Grant Jenks.
The default get uses one Redis GET. Optional statistics add a counter
update. Expiry uses native TTLs, with explicit maintenance for files and
bookkeeping. Entry records use MessagePack and never load pickled data.
"""

import errno
import functools as ft
import math
import os
import os.path as op
import tempfile
import time
import warnings
from contextlib import suppress

import redis

from ._codec import Record, _decode_key, _encode_key, full_name
from ._index import Index
from .disk import ENOVAL, Disk

# Preserve imports and pickles referring to the original redisk.core names.
from .disk import UNKNOWN as UNKNOWN
from .disk import Constant as Constant
from .disk import EmptyDirWarning as EmptyDirWarning
from .disk import JSONDisk as JSONDisk
from .disk import UnknownFileWarning as UnknownFileWarning

# Upper bound on entry lifetime and the default when no TTL is configured.
MAX_TTL_SECS = 7 * 24 * 60 * 60  # 7 days

DEFAULT_SETTINGS = {
    'statistics': 0,  # False
    'eviction_policy': 'least-recently-stored',
    'size_limit': 2**30,  # 1 GiB
    'cull_limit': 10,
    'disk_min_file_size': 2**15,  # 32 KiB
}

# Eviction order never changes on a read.
EVICTION_POLICY = (
    'none',
    'least-recently-stored',
)


def args_to_key(base, args, kwargs, typed, ignore):
    """Create cache key out of function arguments.

    :param tuple base: base of key
    :param tuple args: function arguments
    :param dict kwargs: function keyword arguments
    :param bool typed: include types in cache key
    :param set ignore: positional or keyword args to ignore
    :return: cache key tuple

    """
    if ignore:
        args = tuple(arg for index, arg in enumerate(args) if index not in ignore)
    key = base + args + (None,)
    items = ()
    if kwargs:
        items = sorted((k, v) for k, v in kwargs.items() if k not in ignore)
        key += tuple(part for item in items for part in item)

    if typed:
        key += tuple(type(arg) for arg in args)
        key += tuple(type(value) for _, value in items)

    return key


class Cache:
    """Store small values in Redis and offload large values to local files.

    Each entry has a native Redis TTL capped at seven days. The default
    lifetime is configurable per instance. Run expire() periodically to
    reclaim the files and index entries left after server-side expiry.
    All clients of one namespace must share a dedicated offload directory.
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
        :param cache_key_prefix: non-empty str or bytes prefix for entry
            keys in Redis (default None, uses ``{prefix}:cache:``)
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
        self._nx_get = True
        self._prefix = prefix
        self._key_prefix = cache_key_prefix
        if default_ttl is None:
            self._default_ttl = MAX_TTL_SECS
        else:
            self._default_ttl = min(default_ttl, MAX_TTL_SECS)

        unknown = {
            key
            for key in settings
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
            raise ValueError('eviction_policy must be one of %r' % (EVICTION_POLICY,))

        if offload_folder is None:
            offload_folder = tempfile.mkdtemp(prefix='redisk-')
        directory = op.expandvars(op.expanduser(str(offload_folder)))
        self._directory = op.realpath(directory)
        # Repair walks this entire directory and removes orphaned files.
        # An empty setting must never select the current working directory.
        if not directory or op.dirname(self._directory) == self._directory:
            raise ValueError('offload_folder must be a non-empty, non-root directory')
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

        self._index = Index(self._redis, self._disk, prefix, cache_key_prefix)
        self._meta_key = self._index.meta_key
        self._index_key = self._index.index_key
        self._files_key = self._index.files_key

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
        rkey = self._key_prefix + _encode_key(db_key, raw)
        if rkey in (self._meta_key, self._index_key, self._files_key):
            raise ValueError('cache key conflicts with a Redis bookkeeping key')
        return rkey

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

    def _publish(self, rkey, data, ttl, nx):
        """Return whether SET succeeded and the previous value, if any."""
        if self._set_get and (not nx or self._nx_get):
            try:
                previous = self._redis.set(rkey, data, px=ttl, nx=nx, get=True)
                return not nx or previous is None, previous
            except redis.ResponseError as exc:
                if 'syntax error' not in str(exc).lower():
                    raise
                # Some servers support SET GET but reject combining GET
                # with NX. Remember the two capabilities independently.
                if nx:
                    self._nx_get = False
                else:
                    self._set_get = False
        if nx:
            if self._redis.set(rkey, data, px=ttl, nx=True):
                return True, None
            return False, self._redis.get(rkey)
        previous = self._redis.get(rkey)
        self._redis.set(rkey, data, px=ttl)
        return True, previous

    def _store(
        self, key, rkey, value, ttl, *, read=False, tag=None, old=None, nx=False
    ):
        """Publish a value, retaining its file only if SET takes ownership.

        A missing ttl means update an existing counter with its remaining
        lifetime. Check that lifetime after any slow file I/O and use XX
        so a key that expired in the meantime cannot be revived.
        """
        size, mode, filename, db_value = self._disk.store(value, read, key=key)
        published = False
        replayed_inline = False
        try:
            update = ttl is None
            if update:
                ttl = self._remaining_ttl_ms(rkey)
                if ttl is None:
                    return False

            now = time.time()
            record = Record(now, now + ttl / 1000, tag, size, mode, filename, db_value)
            data = record.pack()
            try:
                if update:
                    published = self._redis.set(rkey, data, px=ttl, xx=True)
                else:
                    published, previous = self._publish(rkey, data, ttl, nx)
                    if not published:
                        # A lost SET NX reply can turn a retry into a conflict.
                        # Only a unique filename proves ownership. An identical
                        # inline record can be indexed but cannot prove success.
                        if filename is None:
                            replayed_inline = previous == data
                        elif previous is not None:
                            with suppress(ValueError, TypeError):
                                published = Record.unpack(previous).filename == filename
                    elif previous is not None and previous != data:
                        # SET GET can return our own write on retry. Recover
                        # the predecessor from the index in that case or if
                        # the old record is unreadable.
                        with suppress(ValueError, TypeError):
                            old = Record.unpack(previous)
            except (redis.ConnectionError, redis.TimeoutError):
                # A lost reply is ambiguous. If Redis is still unavailable,
                # leave a possible orphan for check() rather than break a hit.
                if filename is not None:
                    published = True
                    with suppress(redis.RedisError, ValueError, TypeError):
                        current = self._index.get_record(rkey)
                        published = current is not None and current.filename == filename
                raise
        finally:
            if not published and filename is not None:
                self._disk.remove(filename)

        if not published and not replayed_inline:
            return False

        # After SET succeeds, bookkeeping failures must never remove the
        # published file. check(fix=True) can reconcile the index and totals.
        volume = self._index.store(rkey, record, old)
        if published:
            self._cull(self.cull_limit, volume)
        return bool(published)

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

    def _cull(self, limit, volume):
        if self.eviction_policy == 'none' or (limit is not None and limit <= 0):
            return 0
        return self._index.cull(self.size_limit, limit, volume)

    def touch(self, key, expire=None):
        """Touch `key` in cache and update `expire` time.

        :param key: key for item
        :param float expire: seconds until item expires
            (default None, uses the cache's ``default_ttl``; clamped to MAX_TTL_SECS)
        :return: True if key was touched

        """
        rkey = self._rkey(key)
        record = self._index.get_record(rkey)
        if record is None:
            return False
        if expire is not None and expire <= 0:
            return self._index.delete(rkey, record)

        ttl = self._ttl_ms(expire)
        record = record._replace(expire_time=time.time() + ttl / 1000)
        return bool(self._redis.set(rkey, record.pack(), px=ttl, xx=True))

    def add(self, key, value, expire=None, read=False, tag=None):
        """Add `key` and `value` item to cache.

        Similar to `set`, but only add to cache if key not present.

        Redis inserts the entry atomically with ``SET ... NX``. File creation
        and bookkeeping are separate steps. A transparent retry of an inline
        add after a lost reply can report False even if the first SET succeeded.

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
            key,
            self._rkey(key),
            value,
            self._ttl_ms(expire),
            read=read,
            tag=tag,
            nx=True,
        )

    def incr(self, key, delta=1, default=0):
        """Increment value by delta for item with key.

        If key is missing and default is None then raise KeyError. Else if
        key is missing and default is not None then use default for value.

        Existing entries retain their tag and remaining TTL. The read and
        write are separate, so concurrent increments can lose updates.

        :param key: key for item
        :param int delta: amount to increment (default 1)
        :param int default: value if key is missing (default 0)
        :return: new value for item
        :raises KeyError: if key is not found and default is None

        """
        rkey = self._rkey(key)
        old = self._index.get_record(rkey)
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

        Concurrent decrements can lose updates (see :meth:`incr`).
        Values may be decremented below zero.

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
                return self._disk.fetch(
                    record.mode, record.filename, record.value, read
                )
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
        :param bool read: return an open handle for file-backed binary
            values (default False)
        :param bool expire_time: if True, return expire_time in tuple
            (default False)
        :param bool tag: if True, return tag in tuple (default False)
        :return: value for item or default if key not found

        """
        record = self._index.get_record(self._rkey(key))
        value = self._fetch(record, read)
        if self.statistics:
            self._index.increment('misses' if value is ENOVAL else 'hits')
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
        """Open a file-backed binary value for reading.

        With the default Disk, other values are returned as in get().

        :param key: key matching item
        :return: binary file handle or the decoded value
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

        The read and deletion are separate operations. A concurrent
        write can change the value between them.

        :param key: key for item
        :param default: value to return if key is missing (default None)
        :param bool expire_time: if True, return expire_time in tuple
            (default False)
        :param bool tag: if True, return tag in tuple (default False)
        :return: value for item or default if key not found

        """
        rkey = self._rkey(key)
        record = self._index.get_record(rkey)
        value = self._fetch(record)
        if record is not None and not self._index.delete(rkey, record):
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
        record = self._index.get_record(rkey)
        return record is not None and self._index.delete(rkey, record)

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
            record = Record.unpack(data)
            if not math.isfinite(record.store_time):
                raise ValueError('invalid store time')
            if record.expire_time is not None and not math.isfinite(record.expire_time):
                raise ValueError('invalid expiry time')
            if not isinstance(record.size, int) or record.size < 0:
                raise ValueError('invalid size')
            size = self._disk._check_size(record)
        except (ValueError, TypeError, OSError) as exc:
            if isinstance(exc, OSError) and exc.errno not in (
                None,
                errno.ENOENT,
                errno.ENOTDIR,
            ):
                # A transient filesystem error is not evidence of a bad entry.
                raise
            warnings.warn('invalid cache record %r: %s' % (rkey, exc))
            if fix:
                # A missing file can mean the entire root moved during
                # SCAN. Confirm its identity before discarding the entry.
                self._disk._check_directory()
                self._redis.delete(rkey)
            return None

        if record.size != size:
            warnings.warn(
                'wrong file size for %r: %d != %d' % (rkey, size, record.size)
            )

        invalid_ttl = (
            ttl == -1 or ttl > MAX_TTL_SECS * 1000 or record.expire_time is None
        )
        if invalid_ttl:
            warnings.warn('missing or invalid expiry for %r' % rkey)

        if fix and (invalid_ttl or record.size != size):
            self._disk._check_directory()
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
            if not self._redis.set(rkey, record.pack(), px=ttl, xx=True):
                return None

        return record

    def check(self, fix=False):
        """Check Redis records, the store-time index, counters and files.

        Return a list of warnings. With `fix=True`, repair bookkeeping and
        delete invalid entries and unreferenced files anywhere under the
        cache directory. Stop writers first and use a dedicated directory.
        """
        self._disk._check_directory()
        return self._index.check(self._check_record, fix)

    def evict(self, tag):
        """Remove items with matching `tag` from cache.

        Scan all entries and remove matching items in batches.

        :param tag: tag identifying items
        :return: count of items removed

        """
        deleted, _ = self._index.remove_matching(lambda record: record.tag == tag)
        return deleted

    def expire(self, now=None):
        """Remove expired items from cache and reconcile the index.

        Expiry is normally enforced by the server-side Redis TTL. This
        method removes records whose expire time has passed but which still
        exist (for example due to clock skew). It also releases tracked
        files and index slots left behind by server-side expiry.

        :param float now: current time (default None, ``time.time()`` used)
        :return: count of items removed

        """
        if now is None:
            now = time.time()

        def expired(record):
            return record.expire_time is not None and record.expire_time <= now

        deleted, purged = self._index.remove_matching(expired, purge_stale=True)
        return deleted + purged

    def cull(self):
        """Expire entries and bring disk use down to the configured target.

        Unless the policy is 'none', evict file-backed entries in store-time
        order. Manual eviction ignores the per-write cull limit.

        :return: count of items removed

        """
        expired = self.expire()
        return expired + self._cull(None, self.volume())

    def clear(self):
        """Remove all items from cache.

        Remove a snapshot of keys in batches and reclaim tracked expired
        files. Concurrent writes may occur between batches.

        :return: count of live entries removed

        """
        deleted, _ = self._index.remove_matching(lambda record: True, purge_stale=True)
        return deleted

    def iterkeys(self):
        """Iterate cache keys.

        Keys follow the arbitrary order of Redis SCAN.

        :return: iterator of cache keys

        """
        for rkey in self._index.scan_keys():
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
        hits = self._index.counter('hits')
        misses = self._index.counter('misses')

        if reset:
            self._redis.hset(self._meta_key, mapping={'hits': 0, 'misses': 0})

        self.statistics = 1 if enable else 0

        return (hits, misses)

    def volume(self):
        """Return estimated total size of offloaded value files on disk.

        Counts only file payload bytes. Expired entries can still contribute
        to the estimate until maintenance runs.

        :return: size in bytes

        """
        return self._index.counter('size')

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
        return self._index.counter('count')

    def __getstate__(self):
        if self._redis_url is None:
            raise TypeError(
                'cannot pickle a cache created from a client object;'
                ' construct it with a Redis connection URL instead'
            )
        # Preserve custom Disk constructor options alongside the current
        # values of the public settings, which callers may have changed.
        settings = self._settings.copy()
        settings.update((name, getattr(self, name)) for name in DEFAULT_SETTINGS)
        settings.update(
            cache_key_prefix=self._key_prefix, default_ttl=self._default_ttl
        )
        return (
            self._redis_url,
            self._directory,
            self._prefix,
            type(self._disk),
            settings,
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
