import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from regression import Cancelled, Evidence, Inconclusive, ProbePool, locate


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
