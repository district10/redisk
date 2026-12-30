"""Redis bookkeeping, file reclamation and bounded maintenance requests."""

import re
import warnings
from itertools import islice
from typing import NamedTuple, Optional

import redis

from ._codec import Record, _dumps, _loads

_BATCH_SIZE = 100
_INDEX_PAGE_SIZE = 1000
_MAX_CORRECTIONS = 3


def _batches(items):
    iterator = iter(items)
    while batch := list(islice(iterator, _BATCH_SIZE)):
        yield batch


class _IndexChange(NamedTuple):
    """What an index update replaced and how it changes the counters."""

    previous_score: Optional[float]
    previous_file: Optional[str]
    added: int
    delta: int
    volume: int

    def replaced(self, record):
        return (
            record is not None
            and self.previous_score == record.store_time
            and self.previous_file == record.filename
        )


class Index:
    """Keep the store-time index, offload references and counters together."""

    def __init__(self, client, disk, prefix, cache_key_prefix):
        self._redis = client
        self._disk = disk
        self._key_prefix = cache_key_prefix
        # Redis SCAN MATCH uses glob syntax, including backslash escapes.
        self._key_pattern = re.sub(rb'([*?\[\]\\])', rb'\\\1', cache_key_prefix) + b'*'
        self.meta_key = (prefix + ':meta').encode('utf-8')
        self.index_key = (prefix + ':index').encode('utf-8')
        self.files_key = (prefix + ':files').encode('utf-8')

    def _is_entry_key(self, rkey):
        """Do not trust a glob match or a stale index member on its own."""
        return (
            rkey.startswith(self._key_prefix)
            and rkey not in (self.meta_key, self.index_key, self.files_key)
            and rkey.startswith((b'b', b's', b'i', b'f', b'm'), len(self._key_prefix))
        )

    def scan_keys(self):
        for rkey in self._redis.scan_iter(match=self._key_pattern, count=_BATCH_SIZE):
            if self._is_entry_key(rkey):
                yield rkey

    def _members(self, *, withscores=False):
        """Read bounded pages before making changes to the sorted set."""
        start = 0
        while True:
            page = self._redis.zrange(
                self.index_key,
                start,
                start + _INDEX_PAGE_SIZE - 1,
                withscores=withscores,
            )
            yield from page
            if len(page) < _INDEX_PAGE_SIZE:
                break
            start += len(page)

    def _maintenance_records(self, *, include_index=False):
        """Finish SCAN before mutating the keyspace and ignore duplicates.

        Snapshot only keys, not their potentially large values. Include
        indexed keys for jobs that also reclaim expired entries.
        """
        keys = dict.fromkeys(self.scan_keys())
        if include_index:
            invalid = []
            for rkey in self._members():
                if self._is_entry_key(rkey):
                    keys[rkey] = None
                else:
                    invalid.append(rkey)
            for batch in _batches(invalid):
                self._redis.zrem(self.index_key, *batch)
        for rkey, data, _ in self._read_many(keys):
            yield rkey, Record.unpack(data) if data is not None else None

    def _read_many(self, keys, *, with_ttl=False):
        """Fetch small batches without MULTI/EXEC or a round trip per entry."""
        for batch in _batches(keys):
            with self._redis.pipeline(transaction=False) as pipe:
                for rkey in batch:
                    pipe.get(rkey)
                    if with_ttl:
                        pipe.pttl(rkey)
                # An audit needs the individual replies even if one entry
                # is no longer a Redis string. All other jobs fail fast.
                replies = iter(pipe.execute(raise_on_error=not with_ttl))
            for rkey in batch:
                data = next(replies)
                yield rkey, data, next(replies) if with_ttl else None

    def increment(self, field, delta=1):
        self._redis.hincrby(self.meta_key, field, delta)

    def counter(self, field):
        # A decrement after Redis evicts the metadata hash can start from
        # zero. Keep estimates nonnegative, especially for Python's len().
        # check() inspects the raw hash and can still detect this drift.
        value = self._redis.hget(self.meta_key, field)
        return 0 if value is None else max(0, int(value))

    def get_record(self, rkey):
        data = self._redis.get(rkey)
        return Record.unpack(data) if data is not None else None

    def _exchange(self, rkey, record, old=None):
        """Read and replace the indexed score and file in one pipeline.

        Keep each read next to its write. The commands are not atomic, but
        another writer can finish while the pipeline reply is in flight.
        Charge the difference from the reference this write displaced.
        """
        with self._redis.pipeline(transaction=False) as pipe:
            pipe.zscore(self.index_key, rkey)
            pipe.zadd(self.index_key, {rkey: record.store_time})
            pipe.hget(self.files_key, rkey)
            if record.filename is None:
                pipe.hdel(self.files_key, rkey)
            else:
                pipe.hset(self.files_key, rkey, _dumps([record.filename, record.size]))
            pipe.hget(self.meta_key, 'size')
            score, added, file_info, _, volume = pipe.execute()

        if file_info is not None:
            name, size = _loads(file_info)
        elif old is not None and score == old.store_time:
            # An entry from before the file hash was introduced.
            name, size = old.filename, old.size
        else:
            name, size = None, 0
        return _IndexChange(score, name, added, record.size - size, int(volume or 0))

    def _reconcile_overwrite(self, rkey, record, old_name, change):
        """Restore the live reference when entry and index predecessors differ.

        A delayed SET reply can arrive after a newer writer finishes. On
        older servers two writers can also read the same predecessor with
        separate GET and SET commands, leaving an unobserved file behind.
        """
        displaced = {change.previous_file, record.filename}
        for _ in range(_MAX_CORRECTIONS):
            current = self.get_record(rkey)
            if current is None or (
                current.store_time == record.store_time
                and current.filename == record.filename
            ):
                break
            correction = self._exchange(rkey, current)
            change = change._replace(
                added=change.added + correction.added,
                delta=change.delta + correction.delta,
                volume=correction.volume,
            )
            displaced.add(correction.previous_file)
            if correction.replaced(record):
                break
            # Another writer intervened during correction. Bound the work
            # on a hot key and leave residual drift to check().
            displaced.add(current.filename)
            record = current
        else:
            current = self.get_record(rkey)

        if current is not None:
            displaced.discard(current.filename)
        for filename in displaced - {None, old_name}:
            self._disk.remove(filename)
        return change

    def store(self, rkey, record, old):
        """Account for a published entry, even after a retry or overlapping SET."""
        old_name = old.filename if old is not None else None
        if old_name is not None and old_name != record.filename:
            self._disk.remove(old_name)

        change = self._exchange(rkey, record, old)
        if not change.added and not change.replaced(old):
            change = self._reconcile_overwrite(rkey, record, old_name, change)
        elif change.previous_file not in (None, record.filename, old_name):
            self._disk.remove(change.previous_file)

        if not change.added and not change.delta:
            return change.volume
        with self._redis.pipeline(transaction=False) as pipe:
            if change.added:
                pipe.hincrby(self.meta_key, 'count', change.added)
            if change.delta:
                # HINCRBY returns the new total, avoiding a separate HGET.
                pipe.hincrby(self.meta_key, 'size', change.delta)
            results = pipe.execute()
        return results[-1] if change.delta else change.volume

    def _release(self, count, files):
        """Reconcile a batch of removed index slots and their offloads."""
        if not files:
            if count:
                self.increment('count', -count)
            return 0

        size = sum(size for _, size in files.values())
        try:
            with self._redis.pipeline(transaction=False) as pipe:
                pipe.hdel(self.files_key, *files)
                if count:
                    pipe.hincrby(self.meta_key, 'count', -count)
                if size:
                    pipe.hincrby(self.meta_key, 'size', -size)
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
                pipe.hget(self.files_key, rkey)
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
                pipe.zrem(self.index_key, rkey)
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
            removed = self._redis.zrem(self.index_key, *keys)
            files = {
                key: (records[key].filename, records[key].size)
                for key in keys
                if records[key].filename is not None
            }
            self._release(removed, files)
        return len(keys)

    def delete(self, rkey, record):
        return bool(self._delete_records({rkey: record}))

    def remove_matching(self, matches, *, purge_stale=False):
        """Return separate totals for deleted entries and stale index slots."""
        deleted = purged = 0
        records = self._maintenance_records(include_index=purge_stale)
        for batch in _batches(records):
            if purge_stale:
                stale = [key for key, record in batch if record is None]
                removed, _ = self._purge_stale(stale)
                purged += removed
            deleted += self._delete_records(
                {
                    key: record
                    for key, record in batch
                    if record is not None and matches(record)
                }
            )
        return deleted, purged

    def cull(self, size_limit, limit, volume):
        """Free only the excess disk bytes, in store-time order."""
        excess = volume - size_limit
        count = offset = 0
        while excess > 0:
            members = self._redis.zrange(
                self.index_key, offset, offset + _BATCH_SIZE - 1
            )
            if not members:
                break
            keys = []
            for rkey in members:
                if self._is_entry_key(rkey):
                    keys.append(rkey)
                else:
                    self._redis.zrem(self.index_key, rkey)

            # Reclaim expired entries in this page before choosing any live
            # victims. Only retained slots advance the sorted-set offset.
            stale = []
            candidates = {}
            for rkey, data, _ in self._read_many(keys):
                if data is None:
                    stale.append(rkey)
                    continue
                record = Record.unpack(data)
                if record.size:
                    candidates[rkey] = record
                else:
                    offset += 1

            _, freed = self._purge_stale(stale)
            excess -= freed
            victims = {}
            for rkey, record in candidates.items():
                if excess <= 0 or count + len(victims) == limit:
                    break
                victims[rkey] = record
                excess -= record.size

            removed = self._delete_records(victims)
            count += removed
            if count == limit:
                break
            if removed != len(victims):
                # A concurrent delete or expiry won. Re-read the budget.
                excess = self.counter('size') - size_limit
        return count

    def _check_type_error(self, key, exc, fix):
        """Only a WRONGTYPE reply identifies a mistyped Redis key."""
        # Kvrocks includes an extra prefix on Redis type errors.
        message = str(exc).removeprefix('Invalid argument: ')
        if not isinstance(exc, redis.ResponseError) or not message.startswith(
            'WRONGTYPE'
        ):
            raise exc
        warnings.warn('unexpected Redis type for %r' % key)
        if fix:
            self._redis.delete(key)

    def _read_bookkeeping(self, key, fix):
        """Rebuild a wrong-type bookkeeping key only on explicit repair."""
        try:
            if key == self.index_key:
                return dict(self._members(withscores=True))
            if key == self.files_key:
                return dict(self._redis.hscan_iter(key, count=_INDEX_PAGE_SIZE))
            return self._redis.hgetall(key)
        except redis.ResponseError as exc:
            self._check_type_error(key, exc, fix)
            return {}

    def check(self, check_record, fix):
        """Compare bookkeeping with live records verified by the cache."""
        with warnings.catch_warnings(record=True) as issues:
            warnings.simplefilter('always')
            scores = self._read_bookkeeping(self.index_key, fix)
            files = self._read_bookkeeping(self.files_key, fix)
            meta = self._read_bookkeeping(self.meta_key, fix)
            filenames = set()
            count = size = 0

            # Reuse the scores mapping as the deduplicated key snapshot.
            # A None score marks a missing or already reconciled index slot.
            for rkey in self.scan_keys():
                scores.setdefault(rkey, None)
            keys = filter(self._is_entry_key, scores)
            for rkey, data, ttl in self._read_many(keys, with_ttl=True):
                if isinstance(ttl, redis.RedisError):
                    raise ttl
                if isinstance(data, redis.RedisError):
                    self._check_type_error(rkey, data, fix)
                    continue
                record = check_record(rkey, data, ttl, fix)
                if record is None:
                    continue

                count += 1
                size += record.size
                if scores[rkey] != record.store_time:
                    warnings.warn('wrong or missing index score: %r' % rkey)
                    if fix:
                        self._redis.zadd(self.index_key, {rkey: record.store_time})
                scores[rkey] = None
                if record.filename is not None:
                    filenames.add(record.filename)
                    expected = _dumps([record.filename, record.size])
                    if files.pop(rkey, None) != expected:
                        warnings.warn('wrong or missing file reference: %r' % rkey)
                        if fix:
                            self._redis.hset(self.files_key, rkey, expected)

            for rkey, score in scores.items():
                if score is None:
                    continue
                warnings.warn('stale index member: %r' % rkey)
                if fix:
                    self._redis.zrem(self.index_key, rkey)
            for rkey in files:
                warnings.warn('stale file reference: %r' % rkey)
                if fix:
                    self._redis.hdel(self.files_key, rkey)

            for field, expected in (('count', count), ('size', size)):
                try:
                    actual = int(meta.get(field.encode(), 0))
                except ValueError:
                    actual = None
                if actual != expected:
                    warnings.warn('wrong %s: %r != %d' % (field, actual, expected))
                    if fix:
                        self._redis.hset(self.meta_key, field, expected)

            self._disk._check_files(filenames, fix)
            return issues
