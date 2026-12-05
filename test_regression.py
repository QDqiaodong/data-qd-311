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
                        ReleaseStorageFull, Rollback, locate, plan_rollback)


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


# ---------------------------------------------------------------------------
# Rollback planning: pure review logic
# ---------------------------------------------------------------------------

AE_DEPS = {'a': (), 'b': (), 'c': (), 'd': ('c',), 'e': ()}
AE_COSTS = {'a': 1, 'b': 1, 'c': 4, 'd': 3, 'e': 1}


def config_revision(*names):
    return json.dumps(sorted(names), separators=(',', ':'))


def ae_evidence():
    """The five real classifications the budget-5 a-e localization gathers."""
    return [
        Evidence(config_revision('a', 'c'), 'exit 125'),
        Evidence(config_revision('a', 'b', 'c', 'd'), 'fail'),
        Evidence(config_revision('a', 'c', 'd'), 'fail'),
        Evidence(config_revision('a', 'b', 'c'), 'fail'),
        Evidence(config_revision('a', 'c', 'e'), 'pass'),
    ]


class RollbackPlanningTests(unittest.TestCase):
    def test_ae_evidence_reviews_ac_then_ace_after_lifting_exclusion(self):
        observations = ae_evidence()
        review = plan_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',), observations)
        self.assertIsInstance(review, Rollback)
        self.assertEqual(review.kept, ('a', 'c'))
        self.assertEqual(review.observations, tuple(observations))

        lifted = plan_rollback(AE_DEPS, AE_COSTS, ('a',), (), observations)
        self.assertEqual(lifted.kept, ('a', 'c', 'e'))
        self.assertEqual(lifted.observations, tuple(observations))

        with self.assertRaises(Inconclusive) as caught:
            plan_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',), observations[:3])
        self.assertEqual(len(caught.exception.observations), 3)
        self.assertIn(Evidence(config_revision('a', 'c'), 'exit 125'),
                      caught.exception.observations)

    def test_ranking_is_removal_cost_then_sorted_tuple(self):
        from regression import _RollbackProblem
        problem = _RollbackProblem({'a': (), 'b': ()}, {'a': 1, 'b': 1}, (), ())
        keys = [(key[0], key[1]) for key, _mask, _kept in problem.ranked]
        self.assertEqual(keys, [
            (0, ('a', 'b')),
            (1, ('a',)),
            (1, ('b',)),
            (2, ()),
        ])
        # Unequal removal costs dominate the tuple tie-break.
        costly = _RollbackProblem({'a': (), 'b': ()}, {'a': 100, 'b': 1}, (), ())
        self.assertEqual([kept for _k, _m, kept in costly.ranked],
                         [('a', 'b'), ('a',), ('b',), ()])

    def test_pass_proves_subsets_and_fail_proves_supersets(self):
        deps = {'a': (), 'b': ('a',), 'c': ('a',)}
        costs = {'a': 1, 'b': 1, 'c': 1}
        # Pass at {a,b} proves {a} safe; fail at {a,b,c} rules its supersets
        # (itself only, within three names) out.  The best valid config is ab.
        obs = [Evidence(config_revision('a', 'b'), 'pass'),
               Evidence(config_revision('a', 'b', 'c'), 'fail')]
        result = plan_rollback(deps, costs, (), (), obs)
        self.assertEqual(result.kept, ('a', 'b'))

    def test_neutral_classifications_have_no_inference_force(self):
        obs = [Evidence(config_revision('a'), 'exit 125'),
               Evidence(config_revision('a'), 'timeout'),
               Evidence(config_revision('a'), 'launch error')]
        with self.assertRaises(Inconclusive) as caught:
            plan_rollback({'a': ()}, {'a': 1}, (), (), obs)
        self.assertEqual(caught.exception.observations, tuple(obs))

    def test_contradictory_evidence_raises_value_error(self):
        # Pass at ab proves a safe, but the failing probe at a proves it unsafe.
        contradictory = [Evidence(config_revision('a', 'b'), 'pass'),
                         Evidence(config_revision('a'), 'fail')]
        with self.assertRaises(ValueError):
            plan_rollback({'a': (), 'b': ()}, {'a': 1, 'b': 1}, (), (), contradictory)
        # The same configuration classified both ways is contradictory too.
        same = [Evidence(config_revision('a'), 'pass'),
                Evidence(config_revision('a'), 'fail')]
        with self.assertRaises(ValueError):
            plan_rollback({'a': ()}, {'a': 1}, (), (), same)

    def test_review_accepts_at_most_128_evidence(self):
        obs = [Evidence(config_revision('a'), 'pass') for _ in range(129)]
        with self.assertRaises(ValueError):
            plan_rollback({'a': ()}, {'a': 1}, (), (), obs)

    def test_invalid_problem_inputs_raise_value_error(self):
        valid_obs = []
        bad_problems = [
            ({}, {'a': 1}, (), ()),
            ({name: () for name in [chr(ord('a') + i) for i in range(17)]},
             {chr(ord('a') + i): 1 for i in range(17)}, (), ()),
            ({'a': ('missing',)}, {'a': 1}, (), ()),
            ({'a': ('b',), 'b': ('a',)}, {'a': 1, 'b': 1}, (), ()),
            ({'a': ()}, {'a': 0}, (), ()),
            ({'a': ()}, {'a': 1001}, (), ()),
            ({'a': ()}, {'a': True}, (), ()),
            ({'a': ()}, {}, (), ()),
            ({'a': ()}, {'a': 1, 'b': 2}, (), ()),
            ({'a': ()}, {'a': 1}, ('ghost',), ()),
            ({'a': ()}, {'a': 1}, (), ('ghost',)),
            ({'a': ()}, {'a': 1}, ('a',), ('a',)),
        ]
        for deps, costs, required, excluded in bad_problems:
            with self.assertRaises(ValueError):
                plan_rollback(deps, costs, required, excluded, valid_obs)


# ---------------------------------------------------------------------------
# Rollback through the real shared pool and real probe processes
# ---------------------------------------------------------------------------

AE_PROBE_SOURCE = r'''
import json
import sys
import time

log_path = sys.argv[1]
names = sorted(json.loads(sys.argv[-1]))
key = ''.join(names)
with open(log_path, 'a', encoding='utf-8') as handle:
    handle.write(key + '\n')
if key == 'ac':
    sys.exit(125)
if ('a' in names and 'b' in names) or ('c' in names and 'd' in names):
    sys.exit(1)
sys.exit(0)
'''

BLOCKING_PROBE_SOURCE = r'''
import sys
import time
from pathlib import Path

ready = Path(sys.argv[1])
release = Path(sys.argv[2])
ready.write_text('ready', encoding='ascii')
deadline = time.monotonic() + 30
while release.exists() and time.monotonic() < deadline:
    time.sleep(0.01)
raise SystemExit(0)
'''

TIMEOUT_PROBE_SOURCE = r'''
import json
import sys
import time
from pathlib import Path

log_path = sys.argv[1]
names = sorted(json.loads(sys.argv[-1]))
with open(log_path, 'a', encoding='utf-8') as handle:
    handle.write(''.join(names) + '\n')
if 't' in names:
    time.sleep(0.8)
raise SystemExit(0)
'''


def write_probe(temp, name, source):
    path = Path(temp) / name
    path.write_text(source, encoding='utf-8')
    return path


def wait_for(path, timeout=10.0):
    deadline = time.monotonic() + timeout
    path = Path(path)
    while time.monotonic() < deadline:
        if path.exists():
            return True
        time.sleep(0.01)
    raise AssertionError(f'fixture never saw {path}')


class RollbackPoolTests(unittest.TestCase):
    def test_ae_budget_five_delivers_ac_from_real_evidence(self):
        with TemporaryDirectory() as temp:
            probe = write_probe(temp, 'ae_probe.py', AE_PROBE_SOURCE)
            starts = Path(temp) / 'starts.log'
            pool = ProbePool(Path(temp) / 'pool', 1)
            command = [sys.executable, '-B', str(probe), str(starts)]
            handle = pool.submit_rollback(
                AE_DEPS, AE_COSTS, ('a',), ('e',), ('a', 'c'), command, budget=5, timeout=5)
            result = handle.result(60)
            self.assertEqual(result.kept, ('a', 'c'))
            self.assertEqual(starts.read_text().splitlines(),
                             ['ac', 'abcd', 'acd', 'abc', 'ace'])
            self.assertEqual(result.observations, (
                Evidence(config_revision('a', 'c'), 'exit 125'),
                Evidence(config_revision('a', 'b', 'c', 'd'), 'fail'),
                Evidence(config_revision('a', 'c', 'd'), 'fail'),
                Evidence(config_revision('a', 'b', 'c'), 'fail'),
                Evidence(config_revision('a', 'c', 'e'), 'pass'),
            ))
            # The on-call review of the same evidence reaches the same plan.
            review = plan_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',), result.observations)
            self.assertEqual(review, result)
            # Lifting the exclusion lets the cheaper ace configuration win.
            lifted = plan_rollback(AE_DEPS, AE_COSTS, ('a',), (), result.observations)
            self.assertEqual(lifted.kept, ('a', 'c', 'e'))

    def test_ae_budget_three_returns_inconclusive_with_ac_125(self):
        with TemporaryDirectory() as temp:
            probe = write_probe(temp, 'ae_probe.py', AE_PROBE_SOURCE)
            starts = Path(temp) / 'starts3.log'
            pool = ProbePool(Path(temp) / 'pool', 1)
            command = [sys.executable, '-B', str(probe), str(starts)]
            handle = pool.submit_rollback(
                AE_DEPS, AE_COSTS, ('a',), ('e',), ['a', 'c'], command, budget=3, timeout=5)
            with self.assertRaises(Inconclusive) as caught:
                handle.result(60)
            self.assertEqual(starts.read_text().splitlines(), ['ac', 'abcd', 'acd'])
            self.assertEqual(caught.exception.observations, (
                Evidence(config_revision('a', 'c'), 'exit 125'),
                Evidence(config_revision('a', 'b', 'c', 'd'), 'fail'),
                Evidence(config_revision('a', 'c', 'd'), 'fail'),
            ))

    def test_invalid_rollback_inputs_start_no_probe(self):
        with TemporaryDirectory() as temp:
            probe = write_probe(temp, 'ae_probe.py', AE_PROBE_SOURCE)
            starts = Path(temp) / 'invalid-starts.log'
            command = [sys.executable, '-B', str(probe), str(starts)]
            pool = ProbePool(Path(temp) / 'pool', 1)
            invalid_calls = [
                lambda: pool.submit_rollback({}, AE_COSTS, ('a',), ('e',),
                                             ('a',), command, budget=5),
                lambda: pool.submit_rollback(AE_DEPS, {k: v for k, v in AE_COSTS.items()
                                                      if k != 'e'},
                                             ('a',), ('e',), ('a', 'c'), command, budget=5),
                lambda: pool.submit_rollback({'a': ('b',), 'b': ('a',)},
                                             {'a': 1, 'b': 1}, (), (), ('a',),
                                             command, budget=5),
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('a',), ('a',),
                                             ('a', 'c'), command, budget=5),
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('ghost',), ('e',),
                                             ('a', 'c'), command, budget=5),
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',),
                                             ('a', 'c'), command, budget=0),
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',),
                                             ('a', 'c'), command, budget=129),
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',),
                                             ('a', 'c'), command, budget=True),
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',),
                                             ('a', 'c'), [], budget=5),
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',),
                                             ('a', 'c'), ['x'] * 33, budget=5),
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',),
                                             ('a', 'c'), command, budget=5, timeout=0),
                # Seed must be known, closed and satisfy the constraints.
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',),
                                             ('a', 'e'), command, budget=5),
                lambda: pool.submit_rollback(AE_DEPS, AE_COSTS, ('a',), ('e',),
                                             ('d',), command, budget=5),
            ]
            for call in invalid_calls:
                with self.assertRaises(ValueError):
                    call()
            self.assertFalse(starts.exists(), 'invalid rollback input launched a probe')

    def test_budget_counts_timeout_attempts_and_keeps_classification(self):
        with TemporaryDirectory() as temp:
            probe = write_probe(temp, 'timeout_probe.py', TIMEOUT_PROBE_SOURCE)
            starts = Path(temp) / 'timeout-starts.log'
            pool = ProbePool(Path(temp) / 'pool', 1)
            command = [sys.executable, '-B', str(probe), str(starts)]
            handle = pool.submit_rollback(
                {'a': (), 't': ()}, {'a': 1, 't': 1}, (), (), ('t',),
                command, budget=2, timeout=0.25)
            with self.assertRaises(Inconclusive) as caught:
                handle.result(30)
            self.assertEqual(starts.read_text().splitlines(), ['t', 'at'])
            self.assertEqual([e.result for e in caught.exception.observations],
                             ['timeout', 'timeout'])
            self.assertEqual([e.revision for e in caught.exception.observations],
                             [config_revision('t'), config_revision('a', 't')])

    def test_rollback_cancel_terminates_waiting_probe(self):
        with TemporaryDirectory() as temp:
            probe = write_probe(temp, 'blocking_probe.py', BLOCKING_PROBE_SOURCE)
            ready = Path(temp) / 'block.ready'
            release = Path(temp) / 'block.release'
            release.write_text('hold', encoding='ascii')
            pool = ProbePool(Path(temp) / 'pool', 1)
            command = [sys.executable, '-B', str(probe), str(ready), str(release)]
            handle = pool.submit_rollback(
                {'a': (), 'b': ()}, {'a': 1, 'b': 1}, (), (), ('a',),
                command, budget=5, timeout=3)
            wait_for(ready)
            self.assertTrue(handle.cancel())
            self.assertFalse(handle.cancel())
            with self.assertRaises(Cancelled) as caught:
                handle.result(15)
            self.assertEqual(caught.exception.observations, ())
            release.unlink()
