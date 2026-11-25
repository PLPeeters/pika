"""
Measure the CPU cost of draining a burst through the transport when `send()` accepts few bytes.

Times `_AsyncTransportBase._produce()` on a mock socket that accepts a fixed number of bytes per
`send()`, as a socket whose send buffer is nearly full does. It reports an `SO_SNDBUF` large enough
for the transport to batch up to 64 KiB, and the burst mixes small and large chunks. Each row is the
median over `--bursts` bursts, in milliseconds; no broker is needed. Accepting 65536 bytes or more
never yields a partial send, because the transport batches at most 64 KiB, so 65536 is the baseline.

Run `python utils/benchmark_partial_send.py`. To compare two pika sources, point `PYTHONPATH` at
each checkout and compare the rows; the first line prints the `pika` package the run loaded.
"""

from __future__ import annotations

import argparse
import random
import statistics
from time import perf_counter
from typing import Sequence
from unittest import mock

import pika
from pika.adapters.utils import io_services_utils

DESCRIPTION = (
    'Time transport writes when the socket accepts few bytes per send().')

DEFAULT_ACCEPT_BYTES = (4096, 16384, 65536)
REPORTED_SNDBUF = 1024 * 1024
DEFAULT_BURSTS = 30
DEFAULT_CHUNKS = 2000
SMALL_CHUNK_BYTES = 100
LARGE_CHUNK_BYTES = 4096
SMALL_CHUNK_SHARE = 0.7


class AcceptingSocket:
    """Stands in for a non-blocking socket that accepts `accept_bytes` per `send()`."""

    def __init__(self, accept_bytes: int) -> None:
        self.accept_bytes = accept_bytes

    def fileno(self) -> int:
        return -1

    def getsockopt(self, level: int, option: int) -> int:
        return REPORTED_SNDBUF

    def send(self, data: bytes | memoryview) -> int:
        return min(len(data), self.accept_bytes)


def make_burst(chunks: int) -> list[bytes]:
    """Return a deterministic mix of small and large chunks."""
    rng = random.Random(1)
    return [
        b'x' * (SMALL_CHUNK_BYTES
                if rng.random() < SMALL_CHUNK_SHARE else LARGE_CHUNK_BYTES)
        for _ in range(chunks)
    ]


def measure(sock: AcceptingSocket, burst: Sequence[bytes],
            bursts: int) -> float:
    """Return the median seconds `_produce()` takes to drain `burst`."""
    transport = io_services_utils._AsyncPlaintextTransport(
        sock, mock.Mock(), mock.Mock())
    durations = []
    for _ in range(bursts):
        for chunk in burst:
            transport.write(chunk)
        started = perf_counter()
        transport._produce()
        durations.append(perf_counter() - started)
    return statistics.median(durations)


def _positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f'{text} is not a positive integer')
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=DESCRIPTION)
    parser.add_argument('--accept-bytes',
                        type=_positive_int,
                        nargs='+',
                        default=list(DEFAULT_ACCEPT_BYTES),
                        help='bytes send() accepts per call; one row each')
    parser.add_argument('--bursts', type=_positive_int, default=DEFAULT_BURSTS)
    parser.add_argument('--chunks',
                        type=_positive_int,
                        default=DEFAULT_CHUNKS,
                        help='chunks written per burst')
    args = parser.parse_args(argv)

    burst = make_burst(args.chunks)
    print(f'pika: {pika.__file__}')
    print(f'burst: {len(burst)} chunks, {sum(map(len, burst))} bytes')
    for accept_bytes in args.accept_bytes:
        median = measure(AcceptingSocket(accept_bytes), burst, args.bursts)
        print(f'accept {accept_bytes:>8} bytes per send: '
              f'{median * 1000:.3f} ms')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
