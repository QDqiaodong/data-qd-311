import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from regression import Evidence, Inconclusive, locate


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
