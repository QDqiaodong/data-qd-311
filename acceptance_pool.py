#!/usr/bin/env python3
"""Real-process acceptance scenarios for the process-shared probe pool.

    python3 -B acceptance_pool.py child-release
    python3 -B acceptance_pool.py sigkill
    python3 -B acceptance_pool.py cancel

The harness starts independent caller processes that join the same pool
directory.  Probe programs signal readiness through files, record every real
process start, and acquire a cross-process ``flock`` resource.  The harness
releases A's direct command only after B has actually submitted, and only
trusts process starts, resource acquisition and the returned values.
"""
import fcntl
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

from regression import Cancelled, ProbePool  # noqa: E402

REVISIONS = ('a', 'b', 'c', 'd')


def wait_for(path, timeout=15.0):
    path = Path(path)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return True
        time.sleep(0.005)
    raise AssertionError(f'fixture never saw {path}')


PROBE_SOURCE = r'''
import fcntl, json, os, signal, sys, time

root, mode, revision = sys.argv[1], sys.argv[2], sys.argv[3]

with open(os.path.join(root, "starts.log"), "a") as log:
    log.write(mode + ":" + revision + "\n")

_lock_handle = None

def acquire():
    global _lock_handle
    _lock_handle = open(os.path.join(root, "resource.lock"), "a+")
    fcntl.flock(_lock_handle.fileno(), fcntl.LOCK_EX)
    with open(os.path.join(root, "holders.log"), "a") as log:
        log.write(mode + ":" + revision + "\n")

def helper():
    pid = os.fork()
    if pid == 0:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        with open(os.path.join(root, "helper.pid"), "w") as f:
            f.write(str(os.getpid()))
        while True:
            time.sleep(0.2)
    with open(os.path.join(root, "helper.pid"), "w") as f:
        f.write(str(pid))

if mode == "hold-a" and revision == "a":
    acquire()
    helper()
    open(os.path.join(root, "a.ready"), "w").close()
    while os.path.exists(os.path.join(root, "a.release")):
        time.sleep(0.01)
    raise SystemExit(0)
if mode == "cancel-second" and revision == "d":
    helper()
    open(os.path.join(root, "d.ready"), "w").close()
    while True:
        time.sleep(0.1)
if mode == "cancel-second" and revision in ("a", "b", "c"):
    raise SystemExit(0)
if mode == "fast":
    if revision == "a":
        acquire()
    raise SystemExit(0 if revision in ("a", "b", "c") else 1)
raise SystemExit(0 if revision in ("a", "b", "c") else 1)
'''


def write_fixture(root):
    root = Path(root)
    probe = root / 'probe.py'
    probe.write_text(PROBE_SOURCE)
    (root / 'resource.lock').touch()
    return probe


def command(root, mode):
    return [sys.executable, '-B', str(Path(root) / 'probe.py'), str(root), mode]


def caller(root, mode, cancel_after=None):
    pool = ProbePool(root, 1)
    handle = pool.submit(REVISIONS, command(root, mode), timeout=3)
    print(json.dumps({'event': 'submitted', 'pid': os.getpid()}), flush=True)
    if cancel_after is not None:
        wait_for(Path(root, cancel_after))
        time.sleep(0.15)
        accepted = handle.cancel()
        print(json.dumps({'event': 'cancel', 'accepted': accepted}), flush=True)
        try:
            handle.result(20)
        except Cancelled as error:
            print(json.dumps({'event': 'cancelled',
                              'observations': [[e.revision, e.result]
                                               for e in error.observations]}), flush=True)
            return 0
        raise AssertionError('a cancelled request produced a boundary')
    try:
        boundary = handle.result(20)
    except Cancelled as error:
        print(json.dumps({'event': 'cancelled',
                          'observations': [[e.revision, e.result]
                                           for e in error.observations]}), flush=True)
        return 0
    print(json.dumps({'event': 'result', 'last_good': boundary.last_good,
                      'first_bad': boundary.first_bad,
                      'observations': [[e.revision, e.result]
                                       for e in boundary.observations]}), flush=True)
    return 0


def start_caller(root, mode, cancel_after=None):
    arguments = [sys.executable, '-B', str(Path(__file__).resolve()), 'caller',
                 str(root), mode]
    if cancel_after:
        arguments.append(cancel_after)
    return subprocess.Popen(arguments, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, start_new_session=True)


class Events:
    def __init__(self, process):
        self.process = process
        self.pending = []

    def read(self, event, timeout=20.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            line = self.process.stdout.readline()
            if not line:
                break
            record = json.loads(line)
            if record.get('event') == event:
                return record
            self.pending.append(record)
        stderr = self.process.stderr.read()
        raise AssertionError(f'caller never reported {event!r}; stderr={stderr!r}')

    def finish(self):
        assert self.process.wait(10) == 0
        return self.process


def read_log(path):
    try:
        return Path(path).read_text().split()
    except FileNotFoundError:
        return []


def resource_free(root):
    """Can another process take the shared resource right now?"""
    with open(Path(root) / 'resource.lock', 'a+') as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        return True


def helper_alive(root):
    try:
        pid = int(Path(root, 'helper.pid').read_text())
    except (FileNotFoundError, ValueError):
        return None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def scenario_child_release(root):
    root = Path(root)
    Path(root, 'a.release').touch()
    caller_a = start_caller(root, 'hold-a')
    events_a = Events(caller_a)
    events_a.read('submitted')
    wait_for(root / 'a.ready')
    wait_for(root / 'helper.pid')

    caller_b = start_caller(root, 'fast')
    events_b = Events(caller_b)
    events_b.read('submitted')
    time.sleep(0.3)  # B is registered behind A's slot while A's probe still runs.
    assert helper_alive(root), 'A helper should be alive before release'

    Path(root, 'a.release').unlink()
    record_a = events_a.read('result')
    record_b = events_b.read('result')
    events_a.finish()
    events_b.finish()

    starts = read_log(root / 'starts.log')
    holders = read_log(root / 'holders.log')
    first_a = starts.index('hold-a:a')
    first_d = starts.index('hold-a:d')
    first_b = starts.index('fast:a')
    # B's first probe starts before A's second probe re-queues for its slot.
    assert first_a < first_b < first_d, starts
    # The resource passes from A's first probe straight to B's first probe.
    assert holders[:2] == ['hold-a:a', 'fast:a'], holders
    assert (record_a['last_good'], record_a['first_bad']) == ('c', 'd'), record_a
    assert (record_b['last_good'], record_b['first_bad']) == ('c', 'd'), record_b
    assert helper_alive(root) is False
    return {'starts': starts, 'holders': holders,
            'A': (record_a['last_good'], record_a['first_bad']),
            'B': (record_b['last_good'], record_b['first_bad'])}


def scenario_sigkill(root):
    root = Path(root)
    caller_a = start_caller(root, 'hold-a')
    events_a = Events(caller_a)
    events_a.read('submitted')
    wait_for(root / 'a.ready')
    wait_for(root / 'helper.pid')

    caller_b = start_caller(root, 'fast')
    events_b = Events(caller_b)
    events_b.read('submitted')
    time.sleep(0.2)

    started = time.monotonic()
    os.kill(caller_a.pid, signal.SIGKILL)
    caller_a.wait(10)

    record_b = events_b.read('result', timeout=10)
    events_b.finish()
    elapsed = time.monotonic() - started
    starts = read_log(root / 'starts.log')
    holders = read_log(root / 'holders.log')
    assert (record_b['last_good'], record_b['first_bad']) == ('c', 'd'), record_b
    assert holders[:2] == ['hold-a:a', 'fast:a'], holders
    assert starts[0] == 'hold-a:a', starts
    assert helper_alive(root) is False
    # B acquires the resource before A's original 3 s probe timeout would expire.
    assert elapsed < 3.0, elapsed
    return {'elapsed': round(elapsed, 2), 'starts': starts, 'holders': holders,
            'A_owner': 'killed', 'B': (record_b['last_good'], record_b['first_bad'])}


def scenario_cancel(root):
    root = Path(root)
    caller_a = start_caller(root, 'cancel-second', cancel_after='d.ready')
    events_a = Events(caller_a)
    events_a.read('submitted')
    record_cancel = events_a.read('cancel')
    record_a = events_a.read('cancelled')
    events_a.finish()
    assert record_cancel['accepted'] is True, record_cancel
    # The probe running when cancel was accepted never contributes evidence.
    assert record_a['observations'] == [['a', 'pass']], record_a
    assert helper_alive(root) is False

    caller_b = start_caller(root, 'fast')
    events_b = Events(caller_b)
    events_b.read('submitted')
    record_b = events_b.read('result')
    events_b.finish()

    starts = read_log(root / 'starts.log')
    holders = read_log(root / 'holders.log')
    assert (record_b['last_good'], record_b['first_bad']) == ('c', 'd'), record_b
    assert starts[:2] == ['cancel-second:a', 'cancel-second:d'], starts
    assert starts[2:] == ['fast:a', 'fast:d', 'fast:b', 'fast:c'], starts
    assert holders == ['fast:a'], holders
    assert holder_free(root)
    assert starts[0] == 'cancel-second:a' and starts[1] == 'cancel-second:d'
    return {'A_cancelled_observations': record_a['observations'],
            'B_started_without_A': starts[2] == 'fast:a',
            'holders': holders,
            'B': (record_b['last_good'], record_b['first_bad'])}


def holder_free(root):
    return resource_free(root)


SCENARIOS = {
    'child-release': scenario_child_release,
    'sigkill': scenario_sigkill,
    'cancel': scenario_cancel,
}


def main():
    if sys.argv[1:2] == ['caller']:
        mode = sys.argv[3]
        cancel_after = sys.argv[4] if len(sys.argv) > 4 else None
        raise SystemExit(caller(sys.argv[2], mode, cancel_after))
    scenario = sys.argv[1]
    with tempfile.TemporaryDirectory() as temp:
        write_fixture(temp)
        print(scenario, 'ok', SCENARIOS[scenario](temp))


if __name__ == '__main__':
    main()
