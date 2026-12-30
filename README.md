# redisk

`redisk` stores small cache values in Redis or
[Kvrocks](https://github.com/apache/kvrocks) and offloads large values to
local files. It is derived from
[python-diskcache](https://github.com/grantjenks/python-diskcache).

* A default `get()` needs one Redis `GET`, including for a file-backed value.
  Reads leave the TTL and eviction order unchanged. Enabling statistics
  adds one `HINCRBY` per hit or miss.
* Redis expires every entry. Run `expire()` periodically to reclaim the files
  and bookkeeping left behind by server-side expiry.
* The cache uses ordinary Redis commands and non-transactional pipelines.
  It requires no Lua scripts or background worker.

## Quickstart

```console
$ pip install redisk
```

```python
from redisk import Cache

with Cache(
    redis_conn_url='redis://localhost:6379/0',
    offload_folder='/var/cache/myapp',
    prefix='myapp',
    size_limit=2**30,
    default_ttl=86400,
) as cache:
    cache['key'] = 'small value'
    cache['blob'] = b'x' * 2**20
    cache.set('session', {'user': 42}, expire=3600, tag='sessions')

    assert cache['key'] == 'small value'
    with cache.read('blob') as reader:
        assert reader.read(4) == b'xxxx'

    cache.expire()
```

**Use a dedicated, trusted directory for each namespace.** All clients of
one cache must share its directory, Redis prefixes and serialization settings.
Repair removes unreferenced files anywhere under that directory. Keep
unrelated files and other caches outside it.

## Upgrading from 0.2.0

The entry keys and seven-field MessagePack records keep their existing
format. The new `{prefix}:files` hash lets the cache find files after Redis
expires an entry.

1. Verify that `{prefix}:files` is available and the offload directory
   belongs exclusively to this cache.
2. Pause writes and upgrade all writers. Open the cache with its existing
   prefixes, directory and disk settings.
3. Run `cache.check()` and review its returned warnings. Missing file
   references in the new hash are expected for older offloads.
4. Run `cache.check(fix=True)` once to populate the hash and reconcile the
   index and counters. **This also deletes invalid entries and unreferenced
   files.** Inspect `cache.check()` again before resuming writes.

Older pickled `Cache` instances omitted custom entry prefixes and default
TTLs. Recreate those instances with the original options if needed.

## Configuration

| Argument | Default | Meaning |
| --- | --- | --- |
| `redis_conn_url` | `redis://localhost:6379/0` | Connection URL or a redis-py compatible client |
| `offload_folder` | New temporary directory | Directory shared by the clients of one cache |
| `prefix` | `'redisk'` | Namespace for bookkeeping and the default entry prefix |
| `cache_key_prefix` | `{prefix}:cache:` | Literal non-empty string or bytes prefix for entries |
| `default_ttl` | 7 days | Lifetime in seconds when `expire` is omitted |
| `disk` | `Disk` | Storage class, also accepts `JSONDisk` or a `Disk` subclass |
| `disk_min_file_size` | 32 KiB | Offload threshold in encoded bytes |
| `size_limit` | 1 GiB | Target for the total size of offloaded files |
| `eviction_policy` | `'least-recently-stored'` | Evict oldest stored files first, or use `'none'` |
| `cull_limit` | 10 | Maximum live entries evicted automatically per write |
| `statistics` | Disabled | Track cache hits and misses |

The Redis client must return bytes (`decode_responses=False`). The cache
closes clients it creates from a URL. An existing client stays open after
`close()` or context manager exit. Closing a cache leaves its files in place.

Use a different `prefix` for each cache sharing a Redis database. Reserve
the entire entry prefix, choose non-overlapping prefixes and keep them
separate from bookkeeping keys. Glob characters in prefixes are literal.
An empty or filesystem-root offload path is rejected.

## Lifetime and disk use

`set()` and `add()` use `SET ... PX` with a minimum TTL of one millisecond.
`expire=None` selects `default_ttl`. The maximum lifetime is
`redisk.MAX_TTL_SECS` (seven days). `touch(key)` resets the TTL to the
default. An explicit `touch(key, expire=0)` deletes the entry.
`incr()` and `decr()` preserve an existing entry's remaining TTL and tag.

Redis removes an expired entry immediately from lookups. Its file and
bookkeeping can remain until maintenance or reuse of the key. As a result,
`len(cache)` and `volume()` are estimates. `volume()` counts file payload
bytes only. Redis or Kvrocks manages its own memory and storage.

| Operation | Effect |
| --- | --- |
| `expire()` | Remove expired records, stale index entries and their tracked files |
| `cull()` | Run expiry first, then evict file-backed entries until the disk target is met |
| `evict(tag)` | Remove live entries carrying the tag |
| `clear()` | Remove all live entries and reclaim tracked expired files, keeping hit and miss counts |
| `check()` | Return warnings about records, TTLs, index scores, references, counters and files |
| `check(fix=True)` | Repair bookkeeping, discard invalid records and clean the directory with writers stopped |

Automatic eviction runs after writes above `size_limit`. It skips inline
values and stops at the target or `cull_limit`, so the limit is a soft
budget. Use `cull_limit=0` for manual eviction with `cull()`. The
`'none'` policy disables size-based eviction while retaining expiry.

Routine maintenance batches Redis requests. Full scans for `expire()`,
`evict()`, `clear()` and `check()` keep a deduplicated key snapshot in
memory, so memory use grows with the number and length of keys. Repair
checks record structure and file sizes without verifying file contents.

## Storage and serialization

Entry keys consist of `cache_key_prefix` followed by a type tag and the
encoded Python key. Each value in Redis is a MessagePack array.

```text
(store_time, expire_time, tag, size, mode, filename, value)
```

The default `Disk` supports `None`, booleans, integers from `-2**63` through
`2**64 - 1`, floats, strings, bytes, lists, dictionaries and tuples. Tuples
round-trip through a MessagePack extension. Unsupported objects raise
`TypeError`. Encode them to bytes before storing. Reading a cache entry
never unpickles data.

* Text uses UTF-8 and preserves line endings. Bytes, text and MessagePack
  payloads at or above the threshold go to files. Signed 64-bit integers
  and floats stay inline.
* `set(key, binary_stream, read=True)` streams directly to a file. For
  file-backed binary values, `read(key)` and `get(key, read=True)` return
  an open binary handle. Close it after use. Inline values, text and
  MessagePack objects return their usual decoded values with `Disk`.
* `JSONDisk` uses JSON and zlib for keys and values. Configure compression
  with `disk_compress_level`. The `read=True` path bypasses JSON conversion
  and exposes the stored bytes or binary file. Tags still use MessagePack.
* Custom `Disk` subclasses receive `disk_` options with the prefix removed.
  Generate a fresh relative filename for each write. Paths through symlinks
  or outside the cache directory are rejected.

Each namespace reserves three additional Redis keys.

| Key | Redis type | Purpose |
| --- | --- | --- |
| `{prefix}:meta` | Hash | Entry count, offloaded bytes, hits and misses |
| `{prefix}:index` | Sorted set | Entry keys scored by store time |
| `{prefix}:files` | Hash | File-backed entry keys mapped to MessagePack pairs of relative filename and size |

The Redis commands used for data and maintenance are `GET`, `SET` (with
`PX`, `NX`, `XX` and optionally `GET`), `EXISTS`, `DEL`, `PTTL`, `SCAN`,
`HGET`, `HSET`, `HINCRBY`, `HDEL`, `HGETALL`, `HSCAN`, `ZADD`, `ZSCORE`,
`ZRANGE` and `ZREM`. Servers can support `SET GET` and still reject
`SET NX GET`. The cache remembers which forms work and falls back to a
separate `GET` when needed.

## Concurrency and recovery

`add()` uses atomic `SET ... NX` for the entry. Publishing a record, updating
bookkeeping and removing files are separate operations. Concurrent updates
to one key can lose changes, particularly for `incr()`, `decr()`, `touch()`
and `pop()`. Serialize these operations in your application when necessary.

A failed request may have reached Redis. For example, if a client retries
an inline `add()` after losing the response, the retry can report `False`
even when the first attempt succeeded. Identical inline records cannot
identify the winning writer.

An interrupted write or concurrent cleanup can leave stale references,
incorrect totals or orphan files. A missing file is a cache miss even when
`key in cache` still sees the Redis entry. Use `check()` to inspect the
cache and pause writers before running `check(fix=True)`, which can
otherwise remove files staged by a writer.

## API summary

Mapping operations include `cache[key]`, `cache[key] = value`,
`del cache[key]`, `key in cache`, `len(cache)`, `iter(cache)` and
`reversed(cache)`. Iteration follows Redis `SCAN` order and is unsorted.

* `set(key, value, expire=None, read=False, tag=None)`
* `add(key, value, expire=None, read=False, tag=None)`
* `get(key, default=None, read=False, expire_time=False, tag=False)`
* `pop(key, default=None, expire_time=False, tag=False)`
* `delete(key)`, `touch(key, expire=None)`, `read(key)`
* `incr(key, delta=1, default=0)`, `decr(key, delta=1, default=0)`
* `evict(tag)`, `expire(now=None)`, `cull()`, `clear()`, `check(fix=False)`
* `stats(enable=True, reset=False)`, `volume()`, `iterkeys()`, `close()`
* `memoize(name=None, typed=False, expire=None, tag=None, ignore=())`

`memoize(typed=True)` includes qualified type names in its keys. Keys
returned by iteration can be used for lookup and removal. `expire=0` on
the decorator allows lookups and skips storing new results.

The diskcache transaction, timeout, retry, queue, fanout, Django and recipe
APIs are outside the scope of this package. Settings are local to each
cache instance. There are no read-based LRU or LFU policies.

## Testing

The default suite uses [fakeredis](https://github.com/cunla/fakeredis-py).

```console
$ pip install -e '.[test]'
$ pytest
```

Set `REDISK_TEST_REDIS_URL` to test against a disposable Redis or Kvrocks
database. Tests use unique prefixes and remove their own keys.

```console
$ REDISK_TEST_REDIS_URL=redis://localhost:6666/0 pytest
```

To compare two revisions, run the same benchmark script against each
installation on an idle test server. It reports median latency across
five rounds for inline operations, maintenance and 256 KiB files.

```console
$ REDISK_TEST_REDIS_URL=redis://localhost:6666/0 python benchmarks/cache.py
```

## License

Apache 2.0. Derived from
[python-diskcache](https://github.com/grantjenks/python-diskcache),
Copyright 2016-2023 Grant Jenks. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
