#!/usr/bin/env python3
"""
Offline tests for bounded child-pipe draining (vodsync.iter_bounded_lines and
the two drains built on it: vodsync._drain_stream, vodrec._start_stderr_drain).

Standalone peak-memory measurement (not part of the test run):
    python tests/test_bounded_drain.py --measure
"""

import collections
import gc
import io
import random
import sys
import tracemalloc
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import vodrec  # noqa: E402
import vodsync  # noqa: E402

MIB = 1 << 20
LIMIT = vodsync._STDERR_LINE_LIMIT
READ = 4096


class StrictPipe(io.BytesIO):
    """Binary pipe that only allows readline(0 < size <= READ); records violations."""

    def __init__(self, data):
        super().__init__(data)
        self.violations = []

    def readline(self, size=-1):
        if size is None or not 0 < size <= READ:
            self.violations.append(size)
            raise AssertionError(f"unbounded readline({size!r})")
        return super().readline(size)

    def __iter__(self):
        raise AssertionError("iteration is unbounded")

    def read(self, *args):
        raise AssertionError("read() is unbounded")


def reference(data, strip_all):
    """What the old unbounded code produced: whole line decoded, stripped, then clipped."""
    lines = data.split(b"\n")
    if lines[-1] == b"":
        lines.pop()
    out = []
    for raw in lines:
        text = raw.decode("utf-8", "replace")
        text = text.strip() if strip_all else text.rstrip("\r\n")
        if text or not strip_all:
            out.append(text[:LIMIT])
    return out


def drain_vodsync(pipe):
    buf = collections.deque()
    vodsync._drain_stream(pipe, buf)
    return list(buf)


def drain_vodrec(pipe):
    buf = collections.deque()
    vodrec._start_stderr_drain(pipe, buf).join(10)
    return list(buf)


class TestBoundedDrain(unittest.TestCase):
    def test_long_line_is_read_in_bounded_pieces(self):
        data = b"A" * (2 * MIB) + b"\nnext\r\nError setting option moov_size\n"
        for drain, want in ((drain_vodsync, ["A" * LIMIT, "next", "Error setting option moov_size"]),
                            (drain_vodrec, ["A" * LIMIT, "next", "Error setting option moov_size"])):
            pipe = StrictPipe(data)
            self.assertEqual(drain(pipe), want)
            self.assertEqual(pipe.violations, [])
            self.assertTrue(pipe.closed)

    def test_matches_unbounded_reference(self):
        cases = [b"", b"\n", b"a", b"a\r\r\n", b"  a  \n", b"\xc2\xa0a\xc2\xa0\n", b"a\rb\n",
                 b"a" * 255 + b"\r b\n", b"a" * 255 + b"\r" * 9000 + b"\n", b"a" * 255 + b"\r" * 9000 + b"z\n",
                 b"  " + b"a" * 254 + b"  \n", b"   " + b"a" * 300 + b"\n", b" " * 9000 + b"x\n",
                 b"x" + b" " * 9000 + b"y\n", b"a" * 256 + b" " * 9000 + b"\nafter\n", b"last, no newline"]
        rng = random.Random(1)
        tokens = [b"a", b" ", b"\t", b"\r", b"\n", b"\xc3\xa9", b"\xf0\x9f\x98\x80", b"\xff", b"\xe2\x82", b"x" * 40]
        cases += [b"".join(rng.choice(tokens) * rng.choice([1, 3, 50, 400]) for _ in range(40)) for _ in range(150)]
        for data in cases:
            self.assertEqual(drain_vodsync(StrictPipe(data)), reference(data, False), data[:60])
            self.assertEqual(drain_vodrec(StrictPipe(data)), reference(data, True), data[:60])

    def test_output_independent_of_read_size(self):
        data = ("é€😀 \r ab\n" * 50 + "x" * 600 + "\r\n" + " " * 700 + "y\n").encode()
        for strip_all in (False, True):
            want = reference(data, strip_all)
            for size in (1, 2, 3, 7, 255, 257, READ):
                got = list(vodsync.iter_bounded_lines(io.BytesIO(data), LIMIT, strip_all, size))
                self.assertEqual(got, want, (strip_all, size))

    def test_utf8_split_at_every_read_boundary(self):
        for pad in range(READ - 4, READ + 4):
            data = b"a" * pad + "€é😀".encode() + b"\nok\n"
            self.assertEqual(drain_vodsync(StrictPipe(data)), reference(data, False), pad)

    def test_invalid_and_truncated_utf8_replaced(self):
        data = b"bad \xff\xfe \xe2\x82\nend \xe2\x82"
        self.assertEqual(drain_vodsync(StrictPipe(data)), ["bad \ufffd\ufffd \ufffd", "end \ufffd"])

    def test_read_errors_swallowed_and_pipe_closed(self):
        class Boom:
            closed = False

            def readline(self, size=-1):
                raise OSError("pipe died")

            def close(self):
                self.closed = True

        for drain in (drain_vodsync, drain_vodrec):
            pipe = Boom()
            self.assertEqual(drain(pipe), [])
            self.assertTrue(pipe.closed)

    def test_none_pipe(self):
        self.assertIsNone(vodrec._start_stderr_drain(None, collections.deque()))

    def test_peak_memory_is_independent_of_line_length(self):
        self.assertLess(peak_bytes(MIB), 64 * 1024)


def peak_bytes(size, drain=vodsync._drain_stream):
    """Peak tracemalloc allocation while draining one `size`-byte line with no newline."""
    pipe = io.BytesIO(b"A" * size)
    gc.collect()
    tracemalloc.start()
    try:
        drain(pipe, collections.deque(maxlen=20))
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


if __name__ == "__main__":
    if "--measure" in sys.argv:
        print(f"peak traced bytes draining one {8 * MIB:,}-byte line with no newline: {peak_bytes(8 * MIB):,}")
    else:
        unittest.main()
