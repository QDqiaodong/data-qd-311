#!/usr/bin/env python3
"""Real test-bench acceptance scenarios for durable localizations.

    python3 -B acceptance_durable.py durable

The fixtures are real, independent test benches with their own durable ledger:

  * the durable probe writes exactly one independent ledger receipt per
    attempt and can park before its own exit, so the broker can be frozen and
    killed after the real operation but before it records any 0/1;
  * the trusted lookup only reads that ledger for one attempt id and prints
    ``pass``/``fail``/``missing``;
  * the calibration command runs exactly as supplied and reports through its
    real exit code.

The harness freezes the original broker (SIGSTOP), lets the parked probe
really finish and exit with an exit code the pool never observes, then kills
the broker (SIGKILL).  A separate process re-opens the job and must retrieve
the adjacent boundary through the ledger without re-running the version.  The
same fault window is then used with no receipt at all to exercise the
unsettled/quarantine path and a failing then successful calibration.
"""
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from regression import BenchUnavailable, Inconclusive, ProbePool  # noqa: E402

REVISIONS = ('r1', 'r2', 'r3', 'r4')

# The durable probe.  The bench keeps an independent ledger keyed by the
# pool-wide unique attempt id; the probe parks before exit for a revision the
# harness names in a hold file.  ``noreceipt`` revisions perform the operation
# marker but deliberately write no ledger entry.
PROBE_SOURCE = r'''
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
parked = hold.exists() and revision in hold.read_text().split()
no_receipt = noreceipt.exists() and revision in noreceipt.read_text().split()

# The real bench operation happens first, independently of the pool receipt.
(root / ("opdone-" + bench + "-" + revision)).write_text(attempt)
if not no_receipt:
    record = {"attempt": attempt, "bench": bench, "revision": revision,
              "result": "pass" if revision in ("r1", "r2") else "fail"}
    with (root / "ledger.jsonl").open("a") as handle:
        handle.write(json.dumps(record) + "\n")
        handle.flush()
        os.fsync(handle.fileno())

if parked:
    (root / ("ready-" + bench + "-" + revision)).write_text(attempt)
    while hold.exists() and revision in hold.read_text().split():
        time.sleep(0.02)

# Trusted 0/1 for ordinary revisions; an un-ledgered revision never gives one.
if no_receipt:
    raise SystemExit(2)
raise SystemExit(0 if revision in ("r1", "r2") else 1)
'''

LOOKUP_SOURCE = r'''
import json, os, sys
from pathlib import Path

root = Path(os.environ["FIXTURE_ROOT"])
attempt = sys.argv[-1]
for line in (root / "ledger.jsonl").read_text().splitlines():
    record = json.loads(line)
    if record["attempt"] == attempt:
        sys.stdout.write(record["result"] + "\n")
        raise SystemExit(0)
# Not executed, or executed but not independently booked: both are "missing".
sys.stdout.write("missing\n")
raise SystemExit(0)
'''

CALIBRATION_SOURCE = r'''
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


def wait_for(path, timeout=20.0):
    path = Path(path)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return path
        time.sleep(0.005)
    raise AssertionError(f'fixture never saw {path}')


def broker_pid(pool_root):
    result = subprocess.run(
        ['pgrep', '-f', f'regression.py --broker {pool_root}'],
        capture_output=True, text=True)
    pids = [int(pid) for pid in result.stdout.split()]
    return pids[0] if pids else None


def wait_broker_gone(pool_root, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if broker_pid(pool_root) is None:
            return
        time.sleep(0.02)
    raise AssertionError('broker did not exit after SIGKILL')


def process_exited(pid, timeout=10.0):
    """True once ``pid`` is gone or a zombie its stopped parent cannot reap."""
    deadline = time.monotonic() + timeout
    proc = Path('/proc') / str(pid)
    while time.monotonic() < deadline:
        if not proc.exists():
            return True
        try:
            state = (proc / 'stat').read_text(encoding='ascii').split()[2]
        except OSError:
            return True
        if state in ('Z', 'X', 'x'):
            return True
        time.sleep(0.01)
    return False


def write_fixture(root):
    root = Path(root)
    probe = root / 'probe.py'
    probe.write_text(PROBE_SOURCE)
    lookup = root / 'lookup.py'
    lookup.write_text(LOOKUP_SOURCE)
    calibration = root / 'calibration.py'
    calibration.write_text(CALIBRATION_SOURCE)
    return probe, lookup, calibration


def commands(root):
    return (
        [sys.executable, '-B', str(root / 'probe.py')],
        [sys.executable, '-B', str(root / 'lookup.py')],
        [sys.executable, '-B', str(root / 'calibration.py')],
    )


def start_caller(script, *arguments):
    return subprocess.Popen(
        [sys.executable, '-B', str(Path(__file__).resolve()), script, *arguments],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, start_new_session=True)


def retrieve_caller(pool_root, job, expect):
    """A separate process re-opens the durable job and prints its verdict."""
    process = start_caller('retrieve', str(pool_root), job, expect)
    stdout, stderr = process.communicate(timeout=60)
    assert process.returncode == 0, stderr
    return json.loads(stdout)


def scenario_durable(temp):
    work = Path(temp)
    os.environ['FIXTURE_ROOT'] = str(work)
    probe_cmd, lookup_cmd, calibration_cmd = commands(work)
    pool_root = work / 'pool'
    pool = ProbePool(pool_root, 1)

    # ------------------------------------------------------------------
    # Fault window 1: ledger receipt written, broker killed before the
    # trusted 0/1 is recorded; another process retrieves via the ledger.
    # ------------------------------------------------------------------
    bench_one = 'bench-one'
    (work / f'hold-{bench_one}').write_text('r2')
    handle = pool.submit_durable(
        'job-one', bench_one, REVISIONS, probe_cmd, lookup_cmd, timeout=10)
    wait_for(work / f'ready-{bench_one}-r2')
    job_path = pool_root / 'durable' / 'jobs' / 'job-one.json'
    record = json.loads(job_path.read_text(encoding='utf-8'))
    r2_attempt = record['attempts']['r2']['attempt']
    r2_leader = record['attempts']['r2']['leader']

    # Freeze the broker so it cannot observe the probe's exit, let the parked
    # probe really finish (its exit code is now unknowable to the pool), then
    # hard-kill the frozen broker.
    broker = broker_pid(pool_root)
    os.kill(broker, signal.SIGSTOP)
    (work / f'hold-{bench_one}').unlink()
    assert process_exited(r2_leader), 'parked probe never exited'
    os.kill(broker, signal.SIGKILL)
    wait_broker_gone(pool_root)

    verdict = retrieve_caller(pool_root, 'job-one', 'boundary')
    assert (verdict['last_good'], verdict['first_bad']) == ('r2', 'r3'), verdict
    starts = [line.split(':') for line in (work / 'starts.log').read_text().splitlines()]
    r2_lines = [parts for parts in starts
                if parts[0] == bench_one and parts[1] == 'r2' and parts[2] == r2_attempt]
    assert len(r2_lines) == 1, starts  # the version executed exactly once
    assert handle.result(30).first_bad == 'r3'  # the original handle also survives
    print('window 1: cross-process retrieval with a single execution ok')

    # ------------------------------------------------------------------
    # Fault window 2: a real operation with neither a ledger receipt nor any
    # trusted 0/1; the attempt must settle as unsettled and quarantine the bench.
    # ------------------------------------------------------------------
    bench_two = 'bench-two'
    (work / f'hold-{bench_two}').write_text('r2')
    (work / f'noreceipt-{bench_two}').write_text('r2')
    pool_two = ProbePool(pool_root, 1)
    handle_two = pool_two.submit_durable(
        'job-two', bench_two, REVISIONS, probe_cmd, lookup_cmd, timeout=10)
    wait_for(work / f'ready-{bench_two}-r2')
    wait_for(work / f'opdone-{bench_two}-r2')
    record = json.loads(job_path.with_name('job-two.json').read_text(encoding='utf-8'))
    r2_leader_two = record['attempts']['r2']['leader']
    broker = broker_pid(pool_root)
    os.kill(broker, signal.SIGSTOP)
    (work / f'hold-{bench_two}').unlink()
    assert process_exited(r2_leader_two)
    os.kill(broker, signal.SIGKILL)
    wait_broker_gone(pool_root)

    verdict_two = retrieve_caller(pool_root, 'job-two', 'inconclusive')
    observed = {item[0]: item[1] for item in verdict_two['observations']}
    assert observed == {'r1': 'pass', 'r4': 'fail', 'r2': 'unsettled'}, observed
    bench_record = json.loads(
        (pool_root / 'durable' / 'benches' / f'{bench_two}.json').read_text())
    assert bench_record['quarantine'] == 'job-two', bench_record
    print('window 2: unsettled attempt and quarantine ok')

    pool_three = ProbePool(pool_root, 1)
    pool_three.open_durable('job-two')  # spawn the replacement broker once
    # The quarantined bench refuses every new localization.
    try:
        pool_three.submit_durable('job-two-bis', bench_two, REVISIONS,
                                  probe_cmd, lookup_cmd)
        raise AssertionError('quarantined bench accepted a new job')
    except BenchUnavailable as error:
        assert error.reason == 'quarantined', error.reason
    # Ordinary probes and other benches keep using the shared slots/FIFO.
    ordinary = work / 'ordinary.py'
    ordinary.write_text('import sys\nraise SystemExit(0 if sys.argv[-1] == "a" else 1)\n')
    ordinary_boundary = pool_three.submit(
        ('a', 'b'), [sys.executable, '-B', str(ordinary)]).result(30)
    assert (ordinary_boundary.last_good, ordinary_boundary.first_bad) == ('a', 'b')
    other = pool_three.submit_durable(
        'job-other', 'bench-three', REVISIONS, probe_cmd, lookup_cmd, timeout=10)
    assert other.result(30).first_bad == 'r3'
    print('window 2: ordinary requests and other benches continue ok')

    # ------------------------------------------------------------------
    # Calibration: one failure keeps the bench locked, one success releases it;
    # the finished job keeps its original evidence and result throughout.
    # ------------------------------------------------------------------
    (work / 'calib-mode').write_text('fail')
    assert pool_three.recover_bench(
        bench_two, 'job-two', calibration_cmd, timeout=10) is False
    try:
        pool_three.submit_durable('job-two-bis', bench_two, REVISIONS,
                                  probe_cmd, lookup_cmd)
        raise AssertionError('bench accepted work after a failed calibration')
    except BenchUnavailable as error:
        assert error.reason == 'quarantined', error.reason
    # Only the job that caused the quarantine may calibrate the bench.
    try:
        pool_three.recover_bench(bench_two, 'job-other', calibration_cmd)
        raise AssertionError('wrong calibration job was accepted')
    except ValueError:
        pass

    (work / 'calib-mode').write_text('ok')
    assert pool_three.recover_bench(
        bench_two, 'job-two', calibration_cmd, timeout=10) is True
    bench_record = json.loads(
        (pool_root / 'durable' / 'benches' / f'{bench_two}.json').read_text())
    assert bench_record['quarantine'] is None and bench_record['calibration'] is None
    # The fault-window fixtures are gone, so the calibrated bench behaves normally.
    (work / f'noreceipt-{bench_two}').unlink(missing_ok=True)
    new_handle = pool_three.submit_durable(
        'job-two-new', bench_two, REVISIONS, probe_cmd, lookup_cmd, timeout=10)
    assert new_handle.result(30).first_bad == 'r3'

    # The old job still reports its original unsettled evidence and verdict.
    old = retrieve_caller(pool_root, 'job-two', 'inconclusive')
    assert {item[0]: item[1] for item in old['observations']} == observed
    assert (work / 'calib.log').read_text().splitlines() == [
        f'{bench_two}:fail', f'{bench_two}:ok']
    print('calibration: failure holds, success releases and old evidence is kept ok')
    return {
        'window_one_boundary': (verdict['last_good'], verdict['first_bad']),
        'window_two_observations': observed,
        'calibrations': (work / 'calib.log').read_text().splitlines(),
    }


def caller_retrieve(argv):
    pool_root, job, expect = argv[0], argv[1], argv[2]
    pool = ProbePool(pool_root, 1)
    handle = pool.open_durable(job)
    if expect == 'boundary':
        boundary = handle.result(60)
        print(json.dumps({'last_good': boundary.last_good,
                          'first_bad': boundary.first_bad,
                          'observations': [[e.revision, e.result]
                                           for e in boundary.observations]}))
        return 0
    try:
        handle.result(60)
    except Inconclusive as error:
        print(json.dumps({'observations': [[e.revision, e.result]
                                           for e in error.observations]}))
        return 0
    raise AssertionError(f'job {job} was expected to be inconclusive')


SCENARIOS = {'durable': scenario_durable}


def main():
    if sys.argv[1:2] == ['retrieve']:
        raise SystemExit(caller_retrieve(sys.argv[2:]))
    scenario = sys.argv[1] if len(sys.argv) > 1 else 'durable'
    with tempfile.TemporaryDirectory() as temp:
        write_fixture(temp)
        print(scenario, 'ok', json.dumps(SCENARIOS[scenario](temp), indent=2))


if __name__ == '__main__':
    main()
