"""File storage, integrity checks and cleanup."""

from pathlib import Path

import msgpack
import pytest

from redisk import Cache, Disk


@pytest.mark.parametrize('path_kind', ['absolute', 'parent', 'link', 'linked_dir'])
def test_invalid_record_paths_never_reach_other_files(cache, tmp_path, path_kind):
    root = Path(cache.directory)
    outside = tmp_path / 'other'
    outside.mkdir()
    target = outside / 'data'
    target.write_bytes(b'private')
    if path_kind == 'absolute':
        name = str(target)
    elif path_kind == 'parent':
        name = '../other/data'
    elif path_kind == 'link':
        (root / 'link').symlink_to(target)
        name = 'link'
    else:
        (root / 'link').symlink_to(outside, target_is_directory=True)
        name = 'link/data'

    # Simulate damaged records with a filename that the default Disk would
    # never generate. Exercise each path that consumes this metadata.
    for key in ('delete', 'pop', 'repair'):
        cache[key] = 'value'
        rkey = cache._rkey(key)
        record = msgpack.unpackb(cache._redis.get(rkey))
        record[3:] = [target.stat().st_size, 2, name, None]
        cache._redis.set(rkey, msgpack.packb(record), ex=60)

    assert cache.get('delete') is None
    with pytest.raises(KeyError):
        cache.read('delete')
    assert cache.delete('delete')
    assert cache.pop('pop') is None
    assert cache.check(fix=True)
    assert 'repair' not in cache
    assert target.read_bytes() == b'private'


def test_file_creation_rejects_linked_subdirectory(redis_client, tmp_path, cache_prefix):
    class FixedDisk(Disk):
        def filename(self, key, value):
            return 'link/data', str(Path(self._directory, 'link', 'data'))

    outside = tmp_path / 'other'
    outside.mkdir()
    cache = Cache(
        redis_client, tmp_path / 'offload', prefix=cache_prefix,
        disk=FixedDisk, disk_min_file_size=0,
    )
    Path(cache.directory, 'link').symlink_to(outside, target_is_directory=True)
    with pytest.raises(OSError):
        cache['value'] = b'test'
    assert not list(outside.iterdir())
    assert not list(cache)
