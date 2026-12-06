#!/usr/bin/env python3
"""Real-process acceptance scenarios for paired-latency localization.

    python3 -B acceptance_latency.py latency
    python3 -B acceptance_latency.py slot-sharing

The timing probe prints the ASCII ``R\\t<id>\\t<us>`` / ``T\\t<id>\\t<us>``
stream described in the regression module.  Scenarios are driven through a
real ProbePool broker, real probe processes and real process-group cleanup.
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

from regression import ProbePool  # noqa: E402

REVISIONS = ('r1', 'r2', 'r3', 'r4', 'r5')
SAMPLES = 64
DELTA_US = 100

PROBE_SOURCE = r'''
import json
import os
import signal
import sys
import time
from pathlib import Path

revision = sys.argv[-1]
root = Path(os.environ["ACCEPT_LATENCY_ROOT"])
config = json.loads((root / "config.json").read_text())
samples = config["samples"]
mode = config["modes"].get(revision, "pass")


def emit(kind, index, value):
    sys.stdout.write(f"{kind}\t{index}\t{value}\n")


def stream(swap=False, duplicate=False):
    # Deterministic non-monotonic id order and interleaved R/T lines prove the
    # parser pairs by id regardless of arrival order.  Build the whole stream
    # with a linear join (a growing bytearray would be quadratic) and write it
    # in large binary batches, like a normal buffered probe.
    order = [list(range(samples))[(i * 48271) % samples]
             for i in range(samples)]
    parts = []
    for i in order:
        parts.append(f"R\t{i}\t100\n".encode())
        if swap:
            parts.append(f"T\t{(i + 1) % samples}\t250\n".encode())
        else:
            parts.append(f"T\t{i}\t200\n".encode())
    if duplicate:
        parts.append(b"T\t0\t200\n")
    payload = b''.join(parts)
    out = sys.stdout.buffer
    view = memoryview(payload)
    pos = 0
    while pos < len(view):
        pos += out.write(view[pos:pos + 65536])
    out.flush()


if mode == "stall":
    (root / "stall.ready").write_text("ready")
    deadline = time.monotonic() + 60
    while not (root / "stall.release").exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    stream()
    raise SystemExit(0)

if mode == "holds_stdout":
    pid = os.fork()
    if pid == 0:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        (root / "child.pid").write_text(str(os.getpid()))
        deadline = time.monotonic() + 60
        while not (root / "child.kill").exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        os._exit(0)
    stream()
    sys.stdout.flush()
    time.sleep(0.5)
    os._exit(0)

stream(swap=(mode == "swap"), duplicate=(mode == "duplicate"))
raise SystemExit(0)
'''


def wait_for(path, timeout=20.0):
    path = Path(path)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.01)
    raise AssertionError(f'fixture never saw {path}')


def summarize(result):
    return {
        'status': result.status,
        'last_good': result.last_good,
        'first_bad': result.first_bad,
        'observations': [[o.revision, o.result, o.pairs, o.slow]
                         for o in result.observations],
    }


def scenario_latency(root):
    root = Path(root)
    probe = root / 'probe.py'
    probe.write_text(PROBE_SOURCE)
    command = [sys.executable, '-B', str(probe)]

    # 1. Full data: r1/r2 pass, r3-r5 fail -> located r2/r3.
    (root / 'config.json').write_text(json.dumps({
        'samples': SAMPLES,
        'modes': {'r1': 'pass', 'r2': 'pass', 'r3': 'swap',
                  'r4': 'swap', 'r5': 'swap'},
    }))
    pool = ProbePool(root / 'pool', 2)
    result = pool.submit_latency(
        REVISIONS, command, samples=SAMPLES, delta_us=DELTA_US, max_slow=0,
        budget=5, timeout=20).result(60)
    assert result.status == 'located', summarize(result)
    assert (result.last_good, result.first_bad) == ('r2', 'r3'), summarize(result)
    assert [o.revision for o in result.observations] == ['r1', 'r5', 'r3', 'r2']
    for obs in result.observations:
        assert obs.pairs == SAMPLES
        assert obs.peak_buffer_bytes <= 768 * 1024
        assert obs.peak_scratch_bytes <= 1024 * 1024
    full = summarize(result)

    # 2. One duplicated id on r3: invalid evidence retained, r4 still probed,
    #    and the run delivers the unproven r2/r4 interval as inconclusive.
    (root / 'config.json').write_text(json.dumps({
        'samples': SAMPLES,
        'modes': {'r1': 'pass', 'r2': 'pass', 'r3': 'duplicate',
                  'r4': 'swap', 'r5': 'swap'},
    }))
    pool = ProbePool(root / 'pool2', 2)
    result = pool.submit_latency(
        REVISIONS, command, samples=SAMPLES, delta_us=DELTA_US, max_slow=0,
        budget=5, timeout=20).result(60)
    by_rev = {o.revision: o for o in result.observations}
    assert by_rev['r3'].result == 'invalid_output'
    assert by_rev['r3'].pairs is None and by_rev['r3'].slow is None
    assert result.status == 'inconclusive'
    assert (result.last_good, result.first_bad) == ('r2', 'r4')
    order = [o.revision for o in result.observations]
    assert order.index('r3') < order.index('r4')
    invalid_case = summarize(result)

    # 3. r4 now passes: the invalid r3 is bypassed and r4/r5 is located.
    (root / 'config.json').write_text(json.dumps({
        'samples': SAMPLES,
        'modes': {'r1': 'pass', 'r2': 'pass', 'r3': 'duplicate',
                  'r4': 'pass', 'r5': 'swap'},
    }))
    pool = ProbePool(root / 'pool3', 2)
    result = pool.submit_latency(
        REVISIONS, command, samples=SAMPLES, delta_us=DELTA_US, max_slow=0,
        budget=5, timeout=20).result(60)
    assert result.status == 'located', summarize(result)
    assert (result.last_good, result.first_bad) == ('r4', 'r5')
    assert {o.revision: o.result for o in result.observations}['r3'] == 'invalid_output'
    bypass_case = summarize(result)

    # 4. A reordered, short-read pipe stream (the kernel pipe cannot be read
    #    twice) is paired correctly with the resource limits honoured.  The
    #    full 65536-sample reordered case is covered by measure_latency in the
    #    unit suite at full speed; here a moderate size drives the identical
    #    parser through the real broker pipe without depending on the host's
    #    pipe throughput.
    samples = 4096
    (root / 'config.json').write_text(json.dumps({
        'samples': samples,
        'modes': {rev: 'pass' for rev in REVISIONS},
    }))
    pool = ProbePool(root / 'pool4', 1)
    result = pool.submit_latency(
        REVISIONS, command, samples=samples, delta_us=DELTA_US, max_slow=0,
        budget=2, timeout=40).result(90)
    first = result.observations[0]
    assert first.result == 'pass' and first.pairs == samples and first.slow == 0
    assert first.peak_buffer_bytes <= 768 * 1024
    assert first.peak_scratch_bytes <= 1024 * 1024
    assert not list((root / 'pool4').glob('latency-*'))
    upper_bound = summarize(result)

    return {'full': full, 'invalid_retained': invalid_case,
            'bypass_invalid': bypass_case, 'upper_bound': upper_bound}


def scenario_slot_sharing(root):
    root = Path(root)
    probe = root / 'probe.py'
    probe.write_text(PROBE_SOURCE)
    command = [sys.executable, '-B', str(probe)]
    (root / 'config.json').write_text(json.dumps({
        'samples': SAMPLES,
        'modes': {'r1': 'stall', 'r2': 'pass', 'r3': 'pass',
                  'r4': 'pass', 'r5': 'pass'},
    }))
    pool = ProbePool(root / 'pool', 2)
    latency_handle = pool.submit_latency(
        REVISIONS, command, samples=SAMPLES, delta_us=DELTA_US, max_slow=0,
        budget=5, timeout=30)
    wait_for(root / 'stall.ready')
    time.sleep(0.4)  # the latency probe holds one slot and writes nothing

    # An ordinary submit must be served from the other free slot meanwhile.
    ordinary = root / 'ordinary.py'
    ordinary.write_text('import sys\n'
                        'raise SystemExit(0 if sys.argv[-1] == "a" else 1)\n')
    boundary = pool.submit(
        ('a', 'b'), [sys.executable, '-B', str(ordinary)]).result(30)
    ordinary_ok = (boundary.last_good, boundary.first_bad) == ('a', 'b')
    assert ordinary_ok

    # A descendant holding the stdout pipe keeps the slot until group clear.
    (root / 'config.json').write_text(json.dumps({
        'samples': SAMPLES,
        'modes': {'r1': 'holds_stdout', 'r2': 'pass', 'r3': 'pass',
                  'r4': 'pass', 'r5': 'pass'},
    }))
    held = ProbePool(root / 'held', 1)
    held_handle = held.submit_latency(
        REVISIONS, command, samples=SAMPLES, delta_us=DELTA_US, max_slow=0,
        budget=5, timeout=20)
    wait_for(root / 'child.pid')
    child_pid = int((root / 'child.pid').read_text())
    time.sleep(0.4)
    try:
        os.kill(child_pid, 0)
        child_alive = True
    except ProcessLookupError:
        child_alive = False
    assert child_alive, 'descendant was reaped before the process group cleared'
    (root / 'child.kill').write_text('now')
    held_result = held_handle.result(40)
    assert held_result.observations[0].result == 'pass'

    (root / 'stall.release').write_text('go')
    latency_result = latency_handle.result(40)
    return {'ordinary_served_while_stalled': ordinary_ok,
            'slot_held_until_group_clear': True,
            'latency': summarize(latency_result)}


SCENARIOS = {
    'latency': scenario_latency,
    'slot-sharing': scenario_slot_sharing,
}


def main():
    scenario = sys.argv[1]
    with tempfile.TemporaryDirectory() as temp:
        os.environ['ACCEPT_LATENCY_ROOT'] = temp
        print(scenario, 'ok', json.dumps(SCENARIOS[scenario](temp), sort_keys=True))


if __name__ == '__main__':
    main()
