import io
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from regression import (Cancelled, Evidence, Inconclusive, ProbePool, ProbeHandle,
                        ReleaseStorageFull, locate)


class RegressionTests(unittest.TestCase):
    def test_real_release_probe_and_unavailable_midpoint(self):
        with TemporaryDirectory() as temp:
            result, failed = exercise(Path(temp))
            self.assertEqual((result.last_good, result.first_bad), ('r4', 'r5'))
            self.assertEqual(len(result.observations), 5)
            self.assertEqual(failed, Evidence('r4', 'exit 125'))

    def test_non_bracketing_endpoints_fail(self):
        with self.assertRaises(Inconclusive) as caught:
            locate(('a', 'b'), [sys.executable, '-c', 'raise SystemExit(0)'])
        self.assertEqual(caught.exception.observations, (Evidence('a', 'pass'), Evidence('b', 'pass')))


class PoolTests(unittest.TestCase):
    def test_shared_capacity_and_validation(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'pool'
            pool = ProbePool(root, 2)
            self.assertEqual(pool.slots, 2)
            self.assertEqual(ProbePool(root, 2).slots, 2)
            with self.assertRaises(ValueError):
                ProbePool(root, 3)
            with self.assertRaises(ValueError):
                ProbePool(Path(temp) / 'other', 0)
            with self.assertRaises(ValueError):
                pool.submit(('only',), [sys.executable])
            with self.assertRaises(ValueError):
                pool.submit(('a', 'b'), ['x'] * 33)

    def test_result_timeout_leaves_request_running(self):
        with TemporaryDirectory() as temp:
            pool = ProbePool(Path(temp), 1)
            script = Path(temp) / 'probe.py'
            script.write_text('import sys, time\ntime.sleep(0.4)\n'
                              'raise SystemExit(0 if sys.argv[1] == "a" else 1)\n')
            handle = pool.submit(('a', 'b'), [sys.executable, '-B', str(script)])
            with self.assertRaises(TimeoutError):
                handle.result(0.1)
            boundary = handle.result(2)
            self.assertEqual((boundary.last_good, boundary.first_bad), ('a', 'b'))

    def test_cancel_before_probe_finishes(self):
        with TemporaryDirectory() as temp:
            pool = ProbePool(Path(temp), 1)
            script = Path(temp) / 'probe.py'
            script.write_text('import sys, time, os\n'
                              'open(os.path.join(sys.argv[1], "ready"), "w").close()\n'
                              'time.sleep(30)\n')
            handle = pool.submit(('a', 'b'), [sys.executable, '-B', str(script), temp])
            deadline = time.time() + 10
            while not (Path(temp) / 'ready').exists() and time.time() < deadline:
                time.sleep(0.01)
            self.assertTrue(handle.cancel())
            self.assertFalse(handle.cancel())
            with self.assertRaises(Cancelled) as caught:
                handle.result(10)
            self.assertEqual(caught.exception.observations, ())
            self.assertIsInstance(handle, ProbeHandle)


class Stream:
    def __init__(self, data):
        self.data = bytearray(data)

    def read(self, count):
        chunk = bytes(self.data[:count])
        del self.data[:count]
        return chunk


class ReleaseTests(unittest.TestCase):
    def publish(self, pool, manifest, program, limit):
        return pool.publish_release(Stream(manifest), Stream(program),
                                    manifest_size=len(manifest),
                                    program_size=len(program), byte_limit=limit)

    def test_validation_and_no_active_release(self):
        with TemporaryDirectory() as temp:
            pool = ProbePool(Path(temp), 1)
            self.assertIsNone(pool.active_release())
            with self.assertRaises(RuntimeError):
                pool.submit_release(('a', 'b'))
            with self.assertRaises(ValueError):
                pool.publish_release(b'', io.BytesIO(b'x'), manifest_size=0,
                                     program_size=1, byte_limit=64)
            with self.assertRaises(ValueError):
                pool.publish_release(io.BytesIO(b'{}'), io.BytesIO(b'x'),
                                     manifest_size=2, program_size=1, byte_limit=64)
            with self.assertRaises(ValueError):
                pool.publish_release(io.BytesIO(b'{"a":"1","a":"2","b":"3"}'),
                                     io.BytesIO(b'print(1)\n'), manifest_size=22,
                                     program_size=9, byte_limit=64)

    def test_bound_generation_across_publish(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'pool'
            admin = ProbePool(root, 1)
            program = ('import json, sys\n'
                       'm = json.load(open(sys.argv[1], encoding="utf-8"))\n'
                       'rev = sys.argv[2]\n'
                       'raise SystemExit(0 if m[rev].startswith("g0") and rev in ("r1", "r2") else 1)\n')
            manifest = json.dumps({'r1': 'g0pass', 'r2': 'g0pass',
                                   'r3': 'g0fail', 'r4': 'g0fail'}).encode()
            program = program.encode()
            limit = 4 * (len(manifest) + len(program))
            g0 = self.publish(admin, manifest, program, limit)
            handle = admin.submit_release(('r1', 'r2', 'r3', 'r4'))
            self.assertEqual(handle.generation, g0)
            with self.assertRaises(ValueError):
                admin.submit_release(('r1', 'r9'))
            replacement = json.dumps({'r1': 'g1pass', 'r2': 'g1fail',
                                      'r3': 'g1fail', 'r4': 'g1fail'}).encode()
            g1 = self.publish(admin, replacement, program, limit)
            self.assertNotEqual(g1, g0)
            boundary = handle.result(10)
            self.assertEqual((boundary.last_good, boundary.first_bad), ('r2', 'r3'))
            self.assertEqual((handle.generation, admin.active_release()), (g0, g1))

    def test_storage_refusal_and_retry(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'pool'
            pool = ProbePool(root, 1)
            program = (b'import sys, time\ntime.sleep(0.5)\n'
                       b'raise SystemExit(0 if sys.argv[2] == "a" else 1)\n')
            def manifest(tag):
                # Fixed-width tags keep every payload pair the same size.
                return json.dumps({'a': 'x' * 30 + tag, 'b': tag},
                                  sort_keys=True, separators=(',', ':')).encode()
            pair = len(manifest('A0')) + len(program)
            limit = 2 * pair
            g0 = self.publish(pool, manifest('A0'), program, limit)
            handle = pool.submit_release(('a', 'b'))
            g1 = self.publish(pool, manifest('A1'), program, limit)
            self.assertNotEqual(g0, g1)
            with self.assertRaises(ReleaseStorageFull):
                self.publish(pool, manifest('A2'), program, limit)
            self.assertEqual(pool.active_release(), g1)
            boundary = handle.result(10)
            self.assertEqual((boundary.last_good, boundary.first_bad), ('a', 'b'))
            g2 = self.publish(pool, manifest('A2'), program, limit)
            self.assertEqual(pool.active_release(), g2)
