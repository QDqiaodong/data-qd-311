import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from regression import (BenchUnavailable, Cancelled, DurableHandle, Evidence,
                        Inconclusive, ProbePool, ProbeHandle, ReleaseGateDenied,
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


# ---------------------------------------------------------------------------
# Staged releases and active-vs-candidate regression checks
# ---------------------------------------------------------------------------

CHECK_PROBE_SOURCE = r'''
import hashlib, json, sys
data = sys.stdin.buffer.read()
if data:
    sys.stdout.write(json.dumps({"bytes": len(data),
                                  "sha256": hashlib.sha256(data).hexdigest()}))
    sys.stdout.flush()
raise SystemExit(0)
'''

FAIL_PROBE_SOURCE = r'''
import hashlib, json, sys
data = sys.stdin.buffer.read()
sys.stdout.write(json.dumps({"bytes": len(data),
                              "sha256": hashlib.sha256(data).hexdigest()}))
raise SystemExit(1)
'''


def check_manifest(tag):
    return json.dumps({'r1': f'{tag}-1', 'r2': f'{tag}-2'},
                      sort_keys=True, separators=(',', ':')).encode()


def recorder_command(payload):
    return [sys.executable, '-c',
            'import sys\nsys.stdout.buffer.write(%r)\n' % payload]


class ReleaseCheckTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.pool = ProbePool(self.temp / 'pool', 2)
        manifest = check_manifest('g0')
        program = CHECK_PROBE_SOURCE.encode()
        self.g0 = self.pool.publish_release(
            Stream(manifest), Stream(program), manifest_size=len(manifest),
            program_size=len(program), byte_limit=1 << 20)
        self.program = program
        self.record = recorder_command(b'check-trace-bytes')

    def tearDown(self):
        self._temp.cleanup()

    def stage(self, tag='g1', program=None):
        data = check_manifest(tag)
        program = self.program if program is None else program
        return self.pool.stage_release(
            Stream(data), Stream(program), manifest_size=len(data),
            program_size=len(program), byte_limit=1 << 20)

    def test_staging_keeps_active_and_allows_one_candidate(self):
        self.assertEqual(self.pool.active_release(), self.g0)
        g1 = self.stage()
        self.assertEqual(self.pool.active_release(), self.g0)
        with self.assertRaises(RuntimeError):
            self.stage('g1b')
        # Unknown candidate and in-use candidate are rejected distinctly.
        with self.assertRaises(ValueError):
            self.pool.discard_staged('not-a-candidate')
        handle = self.pool.submit_release_check(g1, 'r1', self.record,
                                                trace_limit=4096)
        with self.assertRaises(RuntimeError):
            self.pool.discard_staged(g1)
        self.assertEqual(handle.result(30).status, 'approved')
        self.pool.discard_staged(g1)  # quota returned once the check ended
        with self.assertRaises(ValueError):
            self.pool.discard_staged(g1)

    def test_approved_regressed_and_inconclusive_verdicts(self):
        failing = FAIL_PROBE_SOURCE.encode()
        g1 = self.stage(program=failing)
        result = self.pool.submit_release_check(
            g1, 'r1', self.record, trace_limit=4096).result(30)
        # Control passes with a matching receipt; trial fails -> regressed.
        self.assertEqual(result.status, 'regressed')
        self.assertEqual(result.control.result, 'pass')
        self.assertEqual(result.trial.result, 'fail')
        self.assertEqual(result.trace_bytes, len(b'check-trace-bytes'))
        self.assertIsNotNone(result.sha256)
        self.pool.discard_staged(g1)

        g_pass = self.stage('g1p')
        approved = self.pool.submit_release_check(
            g_pass, 'r1', self.record, trace_limit=4096).result(30)
        self.assertEqual(approved.status, 'approved')

    def test_over_limit_recording_is_unusable_but_pool_recovers(self):
        g1 = self.stage()
        handle = self.pool.submit_release_check(
            g1, 'r1', recorder_command(b'xyz'), trace_limit=2)
        result = handle.result(30)
        self.assertEqual(result.status, 'inconclusive')
        self.assertIsNone(result.trace_bytes)
        self.assertIsNone(result.sha256)
        self.assertIsNone(result.control)
        self.assertIsNone(result.trial)
        # The next check on the same candidate still runs.
        again = self.pool.submit_release_check(
            g1, 'r1', self.record, trace_limit=4096).result(30)
        self.assertEqual(again.status, 'approved')

    def test_invalid_arguments_start_no_process(self):
        g1 = self.stage()
        with self.assertRaises(ValueError):
            self.pool.submit_release_check(g1, 'r1', self.record, trace_limit=0)
        with self.assertRaises(ValueError):
            self.pool.submit_release_check(
                g1, 'r1', self.record, trace_limit=16 * 1024 * 1024 + 1)
        with self.assertRaises(ValueError):
            self.pool.submit_release_check(g1, 'r9', self.record, trace_limit=4096)
        with self.assertRaises(ValueError):
            self.pool.submit_release_check('unknown', 'r1', self.record,
                                           trace_limit=4096)
        with self.assertRaises(ValueError):
            self.pool.submit_release_check(g1, 'r1', ['x'] * 33, trace_limit=4096)
        with self.assertRaises(ValueError):
            self.pool.submit_release_check(g1, 'r1', self.record,
                                           trace_limit=4096, timeout=0)

    def test_one_slot_pool_rejects_checks(self):
        small = ProbePool(self.temp / 'small', 1)
        manifest = check_manifest('s')
        small.publish_release(Stream(manifest), Stream(self.program),
                              manifest_size=len(manifest),
                              program_size=len(self.program), byte_limit=1 << 20)
        candidate = small.stage_release(
            Stream(check_manifest('s1')), Stream(self.program),
            manifest_size=len(check_manifest('s1')),
            program_size=len(self.program), byte_limit=1 << 20)
        with self.assertRaises(ValueError):
            small.submit_release_check(candidate, 'r1', self.record,
                                       trace_limit=4096)

    def test_promotion_gate_reasons_and_switch(self):
        g1 = self.stage()
        # An unfinished check cannot be promoted.
        pending = self.pool.submit_release_check(g1, 'r1', self.record,
                                                 trace_limit=4096)
        with self.assertRaises(ReleaseGateDenied) as caught:
            pending.promote()
        self.assertEqual(caught.exception.reason, 'unverified')
        approved = pending.result(30)
        self.assertEqual(approved.status, 'approved')

        # Publishing another generation makes the approved base stale.
        g2_manifest = check_manifest('g2')
        g2 = self.pool.publish_release(
            Stream(g2_manifest), Stream(self.program),
            manifest_size=len(g2_manifest), program_size=len(self.program),
            byte_limit=1 << 20)
        with self.assertRaises(ReleaseGateDenied) as caught:
            pending.promote()
        self.assertEqual(caught.exception.reason, 'stale_base')
        self.assertEqual(self.pool.active_release(), g2)

        # A fresh check binds g2; discarding the candidate makes it stale.
        rebound = self.pool.submit_release_check(g1, 'r1', self.record,
                                                 trace_limit=4096)
        self.assertEqual(rebound.result(30).base, g2)
        self.pool.discard_staged(g1)
        with self.assertRaises(ReleaseGateDenied) as caught:
            rebound.promote()
        self.assertEqual(caught.exception.reason, 'stale_candidate')
        self.assertEqual(self.pool.active_release(), g2)

    def test_cancel_raises_cancelled_and_frees_the_check(self):
        g1 = self.stage()
        recorder = self.temp / 'blocking_recorder.py'
        ready = self.temp / 'recorder.ready'
        recorder.write_text(
            'from pathlib import Path\n'
            f'Path({str(ready)!r}).write_text("ready")\n'
            'import time\ntime.sleep(30)\n')
        handle = self.pool.submit_release_check(
            g1, 'r1', [sys.executable, '-B', str(recorder)],
            trace_limit=4096, timeout=20)
        wait_for(ready)
        self.assertTrue(handle.cancel())
        with self.assertRaises(Cancelled):
            handle.result(15)
        # A new check is accepted after the cancelled one terminates.
        follow = self.pool.submit_release_check(g1, 'r1', self.record,
                                                trace_limit=4096)
        self.assertEqual(follow.result(30).status, 'approved')


# ---------------------------------------------------------------------------
# Durable, broker-restart-proof version localizations
# ---------------------------------------------------------------------------

DURABLE_PROBE_SOURCE = r'''
import json, os, sys, time
from pathlib import Path

root = Path(os.environ["FIXTURE_ROOT"])
bench = os.environ["REGRESSION_BENCH"]
attempt = os.environ["REGRESSION_ATTEMPT_ID"]
revision = sys.argv[-1]

with (root / "starts.log").open("a") as handle:
    handle.write(bench + ":" + revision + ":" + attempt + "\n")

hold = root / ("hold-" + bench)
noreceipt = root / ("noreceipt-" + bench)
no_receipt = noreceipt.exists() and revision in noreceipt.read_text().split()

(root / ("opdone-" + bench + "-" + revision)).write_text(attempt)
if not no_receipt:
    record = {"attempt": attempt, "bench": bench, "revision": revision,
              "result": "pass" if revision in ("r1", "r2") else "fail"}
    with (root / "ledger.jsonl").open("a") as handle:
        handle.write(json.dumps(record) + "\n")
        handle.flush()
        os.fsync(handle.fileno())

if hold.exists() and revision in hold.read_text().split():
    (root / ("ready-" + bench + "-" + revision)).write_text(attempt)
    while hold.exists() and revision in hold.read_text().split():
        time.sleep(0.02)

if no_receipt:
    raise SystemExit(2)
raise SystemExit(0 if revision in ("r1", "r2") else 1)
'''

DURABLE_LOOKUP_SOURCE = r'''
import json, os, sys
from pathlib import Path

root = Path(os.environ["FIXTURE_ROOT"])
attempt = sys.argv[-1]
path = root / "ledger.jsonl"
if path.exists():
    for line in path.read_text().splitlines():
        record = json.loads(line)
        if record["attempt"] == attempt:
            sys.stdout.write(record["result"] + "\n")
            raise SystemExit(0)
sys.stdout.write("missing\n")
raise SystemExit(0)
'''

DURABLE_CALIBRATION_SOURCE = r'''
import os, sys
from pathlib import Path

root = Path(os.environ["FIXTURE_ROOT"])
bench = os.environ["REGRESSION_BENCH"]
mode = root / "calib-mode"
verdict = mode.read_text().strip() if mode.exists() else "ok"
with (root / "calib.log").open("a") as handle:
    handle.write(bench + ":" + verdict + "\n")
raise SystemExit(0 if verdict == "ok" else 1)
'''

DURABLE_REVISIONS = ('r1', 'r2', 'r3', 'r4')


def broker_pid(pool_root):
    result = subprocess.run(
        ['pgrep', '-f', f'regression.py --broker {pool_root}'],
        capture_output=True, text=True)
    pids = [int(pid) for pid in result.stdout.split()]
    return pids[0] if pids else None


def kill_broker(pool_root):
    pid = broker_pid(pool_root)
    if pid is not None:
        os.kill(pid, signal.SIGKILL)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and broker_pid(pool_root) is not None:
        time.sleep(0.02)


def durable_commands(root):
    root = Path(root)
    probe = root / 'durable_probe.py'
    lookup = root / 'durable_lookup.py'
    calibration = root / 'durable_calibration.py'
    probe.write_text(DURABLE_PROBE_SOURCE)
    lookup.write_text(DURABLE_LOOKUP_SOURCE)
    calibration.write_text(DURABLE_CALIBRATION_SOURCE)
    return ([sys.executable, '-B', str(probe)],
            [sys.executable, '-B', str(lookup)],
            [sys.executable, '-B', str(calibration)])


class DurableLocalizationTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.temp = Path(self._temp.name)
        os.environ['FIXTURE_ROOT'] = str(self.temp)
        self.probe, self.lookup, self.calibration = durable_commands(self.temp)
        self.pool = ProbePool(self.temp / 'pool', 1)

    def tearDown(self):
        kill_broker(self.temp / 'pool')
        self._temp.cleanup()

    def test_validates_names_and_parameters(self):
        pool = self.pool
        for bad in ('', 'x' * 65, 'has space', 'slash/x', 'dot.x', '中国'):
            with self.assertRaises(ValueError):
                pool.submit_durable(bad, 'bench', DURABLE_REVISIONS,
                                    self.probe, self.lookup)
            with self.assertRaises(ValueError):
                pool.submit_durable('job', bad, DURABLE_REVISIONS,
                                    self.probe, self.lookup)
        with self.assertRaises(ValueError):
            pool.submit_durable('job', 'bench', ('only',), self.probe, self.lookup)
        with self.assertRaises(ValueError):
            pool.submit_durable('job', 'bench', DURABLE_REVISIONS,
                                ['x'] * 33, self.lookup)
        with self.assertRaises(ValueError):
            pool.submit_durable('job', 'bench', DURABLE_REVISIONS,
                                self.probe, ['y'] * 33)
        with self.assertRaises(ValueError):
            pool.submit_durable('job', 'bench', DURABLE_REVISIONS,
                                self.probe, self.lookup, timeout=0)
        with self.assertRaises(ValueError):
            pool.open_durable('unknown job')

    def test_boundary_endpoints_then_bisect_with_unique_attempts(self):
        handle = self.pool.submit_durable(
            'job', 'bench', DURABLE_REVISIONS, self.probe, self.lookup, timeout=10)
        self.assertIsInstance(handle, DurableHandle)
        boundary = handle.result(30)
        self.assertEqual((boundary.last_good, boundary.first_bad), ('r2', 'r3'))
        self.assertEqual([item.revision for item in boundary.observations],
                         ['r1', 'r4', 'r2', 'r3'])
        starts = [line.split(':') for line
                  in (self.temp / 'starts.log').read_text().splitlines()]
        self.assertEqual([parts[1] for parts in starts],
                         ['r1', 'r4', 'r2', 'r3'])
        # Every attempt id is pool-wide unique and the revision is the exec
        # command's last argument (verified by the fixture's ledger mapping).
        self.assertEqual(len({parts[2] for parts in starts}), 4)

    def test_resubmission_returns_original_without_rerunning(self):
        first = self.pool.submit_durable(
            'job', 'bench', DURABLE_REVISIONS, self.probe, self.lookup, timeout=10)
        self.assertEqual(first.result(30).first_bad, 'r3')
        starts = (self.temp / 'starts.log').read_text()
        second = self.pool.submit_durable(
            'job', 'bench', DURABLE_REVISIONS, self.probe, self.lookup, timeout=10)
        self.assertEqual(second.result(10).first_bad, 'r3')
        # No new process started for the identical re-submission.
        self.assertEqual((self.temp / 'starts.log').read_text(), starts)
        with self.assertRaises(ValueError):
            self.pool.submit_durable(
                'job', 'bench', ('r1', 'r2'), self.probe, self.lookup)

    def test_bench_exclusivity_and_reasons(self):
        (self.temp / 'hold-bench-a').write_text('r1')
        self.pool.submit_durable(
            'job-a', 'bench-a', DURABLE_REVISIONS, self.probe, self.lookup, timeout=10)
        wait_for(self.temp / 'ready-bench-a-r1')
        with self.assertRaises(BenchUnavailable) as caught:
            self.pool.submit_durable(
                'job-b', 'bench-a', DURABLE_REVISIONS, self.probe, self.lookup)
        self.assertEqual(caught.exception.reason, 'busy')
        # A different bench is accepted and ordinary probes keep using the pool.
        other = self.pool.submit_durable(
            'job-c', 'bench-c', DURABLE_REVISIONS, self.probe, self.lookup, timeout=10)
        ordinary = self.temp / 'ordinary.py'
        ordinary.write_text('import sys\nraise SystemExit(0 if sys.argv[-1] == "a" else 1)\n')
        ordinary_boundary = self.pool.submit(
            ('a', 'b'), [sys.executable, '-B', str(ordinary)]).result(30)
        self.assertEqual((ordinary_boundary.last_good,
                          ordinary_boundary.first_bad), ('a', 'b'))
        (self.temp / 'hold-bench-a').unlink()
        self.assertEqual(other.result(30).first_bad, 'r3')

    def test_lookup_recovers_result_without_rerunning_after_broker_kill(self):
        pool_root = self.temp / 'pool'
        (self.temp / 'hold-bench-x').write_text('r2')
        handle = self.pool.submit_durable(
            'job-x', 'bench-x', DURABLE_REVISIONS, self.probe, self.lookup, timeout=10)
        wait_for(self.temp / 'ready-bench-x-r2')
        job_path = pool_root / 'durable' / 'jobs' / 'job-x.json'
        record = json.loads(job_path.read_text(encoding='utf-8'))
        r2_attempt = record['attempts']['r2']['attempt']
        r2_leader = record['attempts']['r2']['leader']

        # Freeze the broker, let the parked probe really exit unobserved, then
        # hard-kill the frozen service.
        pid = broker_pid(pool_root)
        os.kill(pid, signal.SIGSTOP)
        (self.temp / 'hold-bench-x').unlink()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and os.path.exists(f'/proc/{r2_leader}'):
            state = Path(f'/proc/{r2_leader}/stat').read_text(encoding='ascii').split()[2]
            if state in ('Z', 'X', 'x'):
                break
            time.sleep(0.02)
        os.kill(pid, signal.SIGKILL)
        kill_broker(pool_root)

        replacement = ProbePool(pool_root, 1)
        reopened = replacement.open_durable('job-x')
        boundary = reopened.result(40)
        self.assertEqual((boundary.last_good, boundary.first_bad), ('r2', 'r3'))
        # The version's single execution command never ran a second time.
        r2_lines = [
            line for line in (self.temp / 'starts.log').read_text().splitlines()
            if line == f'bench-x:r2:{r2_attempt}']
        self.assertEqual(len(r2_lines), 1)
        self.assertEqual(handle.result(40).first_bad, 'r3')

    def test_unconfirmed_attempt_settles_unsettled_and_quarantines_bench(self):
        pool_root = self.temp / 'pool'
        (self.temp / 'hold-bench-q').write_text('r2')
        (self.temp / 'noreceipt-bench-q').write_text('r2')
        handle = self.pool.submit_durable(
            'job-q', 'bench-q', DURABLE_REVISIONS, self.probe, self.lookup, timeout=10)
        wait_for(self.temp / 'ready-bench-q-r2')
        leader = json.loads(
            (pool_root / 'durable' / 'jobs' / 'job-q.json').read_text()
        )['attempts']['r2']['leader']
        pid = broker_pid(pool_root)
        os.kill(pid, signal.SIGSTOP)
        (self.temp / 'hold-bench-q').unlink()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and os.path.exists(f'/proc/{leader}'):
            state = Path(f'/proc/{leader}/stat').read_text(encoding='ascii').split()[2]
            if state in ('Z', 'X', 'x'):
                break
            time.sleep(0.02)
        os.kill(pid, signal.SIGKILL)
        kill_broker(pool_root)

        replacement = ProbePool(pool_root, 1)
        reopened = replacement.open_durable('job-q')
        with self.assertRaises(Inconclusive) as caught:
            reopened.result(40)
        observed = {item.revision: item.result for item in caught.exception.observations}
        self.assertEqual(observed, {'r1': 'pass', 'r4': 'fail', 'r2': 'unsettled'})
        with self.assertRaises(BenchUnavailable) as busy:
            replacement.submit_durable(
                'job-new', 'bench-q', DURABLE_REVISIONS, self.probe, self.lookup)
        self.assertEqual(busy.exception.reason, 'quarantined')
        # Other benches and ordinary requests are unaffected by the quarantine.
        other = replacement.submit_durable(
            'job-other', 'bench-ok', DURABLE_REVISIONS, self.probe, self.lookup,
            timeout=10)
        self.assertEqual(other.result(30).first_bad, 'r3')

    def test_calibration_failure_holds_and_success_releases_bench(self):
        (self.temp / 'noreceipt-bench-c').write_text('r1')
        handle = self.pool.submit_durable(
            'job-c', 'bench-c', ('r1', 'r3'), self.probe, self.lookup, timeout=10)
        with self.assertRaises(Inconclusive):
            handle.result(30)
        with self.assertRaises(ValueError):
            self.pool.recover_bench('bench-c', 'someone-else', self.calibration)
        (self.temp / 'calib-mode').write_text('fail')
        self.assertFalse(
            self.pool.recover_bench('bench-c', 'job-c', self.calibration, timeout=10))
        with self.assertRaises(BenchUnavailable) as busy:
            self.pool.submit_durable(
                'after-fail', 'bench-c', ('r1', 'r3'), self.probe, self.lookup)
        self.assertEqual(busy.exception.reason, 'quarantined')
        (self.temp / 'calib-mode').write_text('ok')
        self.assertTrue(
            self.pool.recover_bench('bench-c', 'job-c', self.calibration, timeout=10))
        (self.temp / 'noreceipt-bench-c').unlink()
        new_handle = self.pool.submit_durable(
            'after-ok', 'bench-c', ('r1', 'r3'), self.probe, self.lookup, timeout=10)
        self.assertEqual(new_handle.result(30).first_bad, 'r3')
        # The old job keeps its original unsettled verdict and evidence.
        with self.assertRaises(Inconclusive) as caught:
            self.pool.open_durable('job-c').result(10)
        self.assertEqual(caught.exception.observations[-1],
                         Evidence('r1', 'unsettled'))
        self.assertEqual((self.temp / 'calib.log').read_text().splitlines(),
                         ['bench-c:fail', 'bench-c:ok'])

    def test_job_capacity_counts_finished_localizations(self):
        for index in range(32):
            self.pool.submit_durable(
                f'job{index}', f'bench{index}', DURABLE_REVISIONS,
                self.probe, self.lookup, timeout=10)
        with self.assertRaises(RuntimeError):
            self.pool.submit_durable(
                'job32', 'bench32', DURABLE_REVISIONS, self.probe, self.lookup)
        # Re-submitting an existing job never consumes a new capacity entry.
        handle = self.pool.submit_durable(
            'job0', 'bench0', DURABLE_REVISIONS, self.probe, self.lookup, timeout=10)
        self.assertEqual(handle.result(60).first_bad, 'r3')

    def test_owner_exit_does_not_withdraw_durable_order(self):
        # The caller process exits immediately after acceptance; the broker
        # keeps the localization and another process re-opens it.
        script = (
            'import sys\n'
            f'sys.path.insert(0, {str(Path(__file__).resolve().parent)!r})\n'
            'from regression import ProbePool\n'
            f'pool = ProbePool({str(self.temp / "pool")!r}, 1)\n'
            f'pool.submit_durable("owner-gone", "bench-g", {tuple(DURABLE_REVISIONS)!r}, '
            f'{tuple(self.probe)!r}, {tuple(self.lookup)!r}, timeout=10)\n')
        caller = subprocess.run([sys.executable, '-B', '-c', script],
                                capture_output=True, text=True)
        self.assertEqual(caller.returncode, 0, caller.stderr)
        boundary = self.pool.open_durable('owner-gone').result(40)
        self.assertEqual((boundary.last_good, boundary.first_bad), ('r2', 'r3'))
