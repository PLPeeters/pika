"""Tests for the partial-send benchmark."""

import contextlib
import importlib.util
import io
import unittest
from pathlib import Path
from unittest import mock

from pika.adapters.utils import io_services_utils

_SCRIPT = Path(
    __file__).resolve().parents[2] / 'utils' / 'benchmark_partial_send.py'
_SPEC = importlib.util.spec_from_file_location('benchmark_partial_send',
                                               _SCRIPT)
_BENCHMARK = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_BENCHMARK)


class _RecordingSocket(_BENCHMARK.AcceptingSocket):

    def __init__(self, accept_bytes):
        super().__init__(accept_bytes)
        self.sent = bytearray()
        self.send_sizes = []

    def send(self, data):
        accepted = super().send(data)
        self.sent.extend(data[:accepted])
        self.send_sizes.append(accepted)
        return accepted


class MeasureTests(unittest.TestCase):

    def test_burst_is_deterministic_and_mixes_chunk_sizes(self):
        burst = _BENCHMARK.make_burst(200)
        self.assertEqual(burst, _BENCHMARK.make_burst(200))
        self.assertEqual({len(chunk) for chunk in burst}, {
            _BENCHMARK.SMALL_CHUNK_BYTES,
            _BENCHMARK.LARGE_CHUNK_BYTES,
        })

    def test_every_burst_is_delivered_in_order_within_the_accept_limit(self):
        burst = [bytes([65 + i]) * (50 + 30 * i) for i in range(20)]
        sock = _RecordingSocket(100)

        _BENCHMARK.measure(sock, burst, bursts=3)

        self.assertEqual(bytes(sock.sent), b''.join(burst) * 3)
        self.assertEqual(max(sock.send_sizes), 100)

    def test_timer_starts_with_the_burst_queued_and_unsent(self):
        burst = [b'x' * 30] * 4
        sock = _RecordingSocket(50)
        transports = []
        reads = []

        real_transport = io_services_utils._AsyncPlaintextTransport

        def make_transport(*args):
            transports.append(real_transport(*args))
            return transports[0]

        def perf_counter():
            reads.append(
                (transports[0].get_write_buffer_size(), len(sock.sent)))
            return len(reads)

        with contextlib.ExitStack() as stack:
            stack.enter_context(
                mock.patch.object(_BENCHMARK.io_services_utils,
                                  '_AsyncPlaintextTransport', make_transport))
            stack.enter_context(
                mock.patch.object(_BENCHMARK,
                                  'perf_counter',
                                  side_effect=perf_counter))
            _BENCHMARK.measure(sock, burst, bursts=2)

        total = sum(map(len, burst))
        # Reads alternate start, end; a start read sees the whole burst queued.
        self.assertEqual(reads[0::2], [(total, 0), (total, total)])
        self.assertEqual(reads[1::2], [(0, total), (0, 2 * total)])

    def test_median_of_the_burst_durations_is_returned(self):
        # Two clock reads per burst: durations 1, 5 and 2 seconds.
        clock = iter([0, 1, 10, 15, 20, 22])
        with mock.patch.object(_BENCHMARK,
                               'perf_counter',
                               side_effect=lambda: next(clock)):
            median = _BENCHMARK.measure(_BENCHMARK.AcceptingSocket(10),
                                        [b'x'] * 3,
                                        bursts=3)
        self.assertEqual(median, 2)


class MainTests(unittest.TestCase):

    def run_main(self, argv):
        stdout = io.StringIO()
        with contextlib.ExitStack() as stack:
            stack.enter_context(contextlib.redirect_stdout(stdout))
            # Two clock reads per burst, each burst 2 ms.
            ticks = (tick / 1000 for tick in range(0, 1000, 2))
            stack.enter_context(
                mock.patch.object(_BENCHMARK,
                                  'perf_counter',
                                  side_effect=lambda: next(ticks)))
            code = _BENCHMARK.main(argv)
        return code, stdout.getvalue().splitlines()

    def test_prints_the_source_burst_and_one_row_per_accept_size(self):
        code, lines = self.run_main([
            '--accept-bytes', '4096', '65536', '--bursts', '2', '--chunks', '5'
        ])

        self.assertEqual(code, 0)
        self.assertEqual(lines[0], f'pika: {_BENCHMARK.pika.__file__}')
        self.assertRegex(lines[1], r'^burst: 5 chunks, \d+ bytes$')
        self.assertEqual(lines[2:], [
            'accept     4096 bytes per send: 2.000 ms',
            'accept    65536 bytes per send: 2.000 ms',
        ])

    def test_defaults_report_every_default_accept_size(self):
        _, lines = self.run_main(['--bursts', '1', '--chunks', '5'])
        self.assertEqual(len(lines) - 2, len(_BENCHMARK.DEFAULT_ACCEPT_BYTES))

    def test_non_positive_arguments_are_rejected(self):
        for argv in (['--accept-bytes', '0'], ['--bursts',
                                               '0'], ['--chunks', '-1']):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(
                        io.StringIO()), self.assertRaises(SystemExit) as raised:
                    _BENCHMARK.main(argv)
                self.assertEqual(raised.exception.code, 2)


if __name__ == '__main__':
    unittest.main()
