"""Measure end-to-end cache latency on a disposable Redis or Kvrocks server."""

import os
import statistics
import tempfile
import time
import uuid

import redis

import redisk


def run_round(client):
    prefix = 'redisk-bench-' + uuid.uuid4().hex
    inline = bytes(range(256)) * 4
    binary = b'x' * (256 * 1024)
    lines = b'\n' * len(binary)
    times = {}

    def measure(name, count, operation):
        start = time.perf_counter_ns()
        for index in range(count):
            operation(index)
        times[name] = (time.perf_counter_ns() - start) / (1000 * count)

    try:
        with (
            tempfile.TemporaryDirectory() as folder,
            redisk.Cache(client, folder, prefix=prefix) as cache,
        ):
            measure('insert 1 KiB', 400, lambda i: cache.set(i, inline))
            measure('overwrite 1 KiB', 400, lambda i: cache.set(i, inline))
            measure('hit 1 KiB', 400, cache.get)
            measure('miss', 400, lambda i: cache.get(i + 400))
            measure('add 1 KiB', 200, lambda i: cache.add(i + 400, inline))
            assert len(cache) == 600
            measure('check 600 entries', 1, lambda _: cache.check())
            measure(
                'evict absent tag, 600 entries', 1, lambda _: cache.evict('missing')
            )
            measure('clear 600 entries', 1, lambda _: cache.clear())
            assert len(cache) == 0
            measure('write 256 KiB binary', 20, lambda i: cache.set(i, binary))
            measure('read 256 KiB binary', 100, lambda i: cache.get(i % 20))
            measure('write 256 KiB of newlines', 10, lambda i: cache.set(i + 20, lines))
            assert cache[0] == binary and cache[20] == lines
        return times
    finally:
        keys = list(client.scan_iter(match=prefix + ':*'))
        if keys:
            client.delete(*keys)


def main():
    url = os.environ.get('REDISK_TEST_REDIS_URL')
    if not url:
        raise SystemExit('Set REDISK_TEST_REDIS_URL to a disposable database.')
    with redis.Redis.from_url(url) as client:
        client.ping()
        rounds = [run_round(client) for _ in range(5)]
    print(f'redisk {redisk.__version__}, median of {len(rounds)} rounds')
    for name in rounds[0]:
        median = statistics.median(sample[name] for sample in rounds)
        print(f'{name:32} {median:10.1f} us/op')


if __name__ == '__main__':
    main()
