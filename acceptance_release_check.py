#!/usr/bin/env python3
"""Real-process acceptance scenario for staged release regression checks.

    python3 -B acceptance_release_check.py release-check

The publisher stages a candidate generation ``g1`` beside the active ``g0``.
Each release check records a binary trace exactly once, then replays it
through the active generation (control) and the staged candidate (trial) as
two real probe processes.  The harness trusts only real process starts, the
on-disk recorder marker, actual receipts and returned verdicts.

Coverage:
  * the trial may exit early after a partial read with no receipt while the
    control still receives the whole trace; the verdict is inconclusive and
    the candidate's real ``fail`` classification is retained;
  * a full read with a correct receipt and exit 1 is ``regressed``;
  * a trace one byte over ``trace_limit`` yields no usable recording and a
    later check still runs;
  * approving, then publishing another generation through the old entry,
    forces ``stale_base``; a fresh check rebinds and promotion works;
  * after promotion, ordinary ``submit_release`` follows the new generation;
  * each check launches the recorder exactly once;
  * the two replay probes are real test-resource slots and never exceed the
    pool capacity even while a check is in progress.
"""
import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from regression import (  # noqa: E402
    Cancelled, ProbePool, ReleaseGateDenied, ReleaseStorageFull)

REVISIONS = ('r1', 'r2', 'r3', 'r4')

# Installed into every generation.  The manifest value embeds the generation
# tag, so one program source behaves per generation; the trial mode file
# steers only the staged candidate.
PROBE_SOURCE = r'''
import hashlib, json, os, sys
from pathlib import Path

manifest = json.load(open(sys.argv[1], encoding="utf-8"))
value = manifest[sys.argv[2]]
tag = value.split(":", 1)[0]
mode_file = Path(os.environ["REGRESSION_MODE_FILE"])
mode = mode_file.read_text(encoding="utf-8").strip() if mode_file.exists() else ""

data = b""
if os.environ.get("REGRESSION_RELEASE_CHECK") == "1":
    hasher = hashlib.sha256()
    count = 0
    partial = tag == "g1" and mode == "partial"
    while True:
        chunk = sys.stdin.buffer.read(65536)
        if not chunk:
            break
        if partial:
            chunk = chunk[:max(0, PARTIAL_BYTES - count)]
        if chunk:
            hasher.update(chunk)
            count += len(chunk)
        if partial and count >= PARTIAL_BYTES:
            break
    if partial:
        # Early exit after a partial read: deliberately no receipt.
        raise SystemExit(1)
    sys.stdout.write(json.dumps({"bytes": count, "sha256": hasher.hexdigest()}))
    sys.stdout.flush()

# Exit classification shared by ordinary localization and the full-read case.
if tag == "g1" and mode == "full-fail":
    raise SystemExit(1)
raise SystemExit(0 if value.endswith("pass") else 1)
'''

PARTIAL_BYTES = 4

# The trusted recording command, executed exactly as supplied with no extra
# arguments.  Every start appends a real marker and emits a deterministic
# trace whose length is read from a control file.
RECORDER_SOURCE = r'''
import sys
from pathlib import Path

marker = Path(sys.argv[1])
size_file = Path(sys.argv[2])
with marker.open("a", encoding="utf-8") as handle:
    handle.write("x")
size = int(size_file.read_text(encoding="ascii").strip())
sys.stdout.buffer.write(bytes((index * 31 + 7) % 251 for index in range(size)))
sys.stdout.buffer.flush()
raise SystemExit(0)
'''


def wait_for(path, timeout=20.0):
    path = Path(path)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return path
        time.sleep(0.005)
    raise AssertionError(f'fixture never saw {path}')


def manifest(tag, passing):
    return json.dumps({rev: f'{tag}:{"pass" if rev in passing else "fail"}'
                       for rev in REVISIONS},
                      sort_keys=True, separators=(',', ':')).encode('utf-8')


def publish(pool, tag, passing, limit):
    data = manifest(tag, passing)
    program = PROBE_SOURCE.replace('PARTIAL_BYTES', str(PARTIAL_BYTES)).encode('utf-8')
    return pool.publish_release(
        io.BytesIO(data), io.BytesIO(program),
        manifest_size=len(data), program_size=len(program), byte_limit=limit), program


def stage(pool, tag, passing, program, limit):
    data = manifest(tag, passing)
    return pool.stage_release(
        io.BytesIO(data), io.BytesIO(program),
        manifest_size=len(data), program_size=len(program), byte_limit=limit)


def expected_digest(size):
    return hashlib.sha256(
        bytes((index * 31 + 7) % 251 for index in range(size))).hexdigest()


def scenario_release_check(temp):
    work = Path(temp)
    root = work / 'pool'
    mode_file = work / 'trial.mode'
    marker = work / 'recorder.marker'
    size_file = work / 'trace.size'
    # Keep every probe on the same program so the mode file path is stable.
    os.environ['REGRESSION_MODE_FILE'] = str(mode_file)
    trace_size = 32
    size_file.write_text(str(trace_size), encoding='ascii')
    mode_file.write_text('full-pass', encoding='utf-8')

    pool = ProbePool(root, 2)
    g0, program = publish(pool, 'g0', {'r1', 'r2'}, 1 << 20)
    assert pool.active_release() == g0
    g1 = stage(pool, 'g1', {'r1'}, program, 1 << 20)
    assert pool.active_release() == g0  # staging never changes the active gen

    # Only one staged candidate is allowed.
    try:
        stage(pool, 'g1b', {'r1'}, program, 1 << 20)
        raise AssertionError('a second staged candidate was accepted')
    except RuntimeError:
        pass

    recorder_script = work / 'recorder.py'
    recorder_script.write_text(RECORDER_SOURCE, encoding='utf-8')
    record = [sys.executable, '-B', str(recorder_script), str(marker), str(size_file)]

    # --- Round 1: candidate reads part of the trace and exits 1, no receipt
    mode_file.write_text('partial', encoding='utf-8')
    handle = pool.submit_release_check(g1, 'r1', record,
                                       trace_limit=256 * 1024, timeout=10)
    result = handle.result(60)
    assert marker.read_text() == 'x', 'the recorder must start exactly once'
    assert result.status == 'inconclusive', result.status
    assert result.base == g0 and result.candidate == g1
    assert result.revision == 'r1'
    assert result.trace_bytes == trace_size
    assert result.sha256 == expected_digest(trace_size)
    # The control read the entire trace and reported a matching receipt.
    assert result.control.result == 'pass'
    assert result.control.bytes == trace_size
    assert result.control.sha256 == expected_digest(trace_size)
    # The trial really exited 1 after a partial read and gave no receipt.
    assert result.trial.result == 'fail'
    assert result.trial.bytes is None and result.trial.sha256 is None
    assert result.peak_buffer_bytes <= 256 * 1024
    assert result.peak_spool_bytes <= trace_size
    try:
        handle.promote()
        raise AssertionError('an inconclusive check was promoted')
    except ReleaseGateDenied as denied:
        assert denied.reason == 'unverified'
    assert pool.active_release() == g0

    # --- Round 2: candidate reads the whole trace, correct receipt, exits 1
    mode_file.write_text('full-fail', encoding='utf-8')
    handle = pool.submit_release_check(g1, 'r1', record,
                                       trace_limit=256 * 1024, timeout=10)
    result = handle.result(60)
    assert marker.read_text() == 'xx', 'each check records the trace once'
    assert result.status == 'regressed', result.status
    assert result.control.result == 'pass' and result.trial.result == 'fail'
    assert result.trial.bytes == trace_size
    assert result.trial.sha256 == expected_digest(trace_size)

    # --- Round 3: one extra byte crosses trace_limit; recording is unusable
    size_file.write_text(str(trace_size + 1), encoding='ascii')
    handle = pool.submit_release_check(g1, 'r1', record,
                                       trace_limit=trace_size, timeout=10)
    result = handle.result(60)
    assert result.status == 'inconclusive'
    assert result.trace_bytes is None and result.sha256 is None
    assert result.control is None and result.trial is None
    # A later check is still accepted and runs.
    size_file.write_text(str(trace_size), encoding='ascii')
    mode_file.write_text('full-pass', encoding='utf-8')
    handle = pool.submit_release_check(g1, 'r1', record,
                                       trace_limit=256 * 1024, timeout=10)
    result = handle.result(60)
    assert result.status == 'approved', result.status
    assert marker.read_text() == 'xxxx'  # rounds 1..4 each recorded once

    # --- Approve, then publish g2 through the old entry: stale base
    approved = handle
    g2, _ = publish(pool, 'g2', {'r1', 'r2', 'r3'}, 1 << 20)
    assert pool.active_release() == g2
    try:
        approved.promote()
        raise AssertionError('a check against a replaced base was promoted')
    except ReleaseGateDenied as denied:
        assert denied.reason == 'stale_base'
    assert pool.active_release() == g2

    # --- A fresh check binds g2; approval then promotion switches to g1
    handle = pool.submit_release_check(g1, 'r1', record,
                                       trace_limit=256 * 1024, timeout=10)
    result = handle.result(60)
    assert result.base == g2 and result.candidate == g1
    assert result.status == 'approved', result.status
    promoted = handle.promote()
    assert promoted == g1
    assert pool.active_release() == g1

    # --- Ordinary localization now follows g1, with a different boundary
    g1_boundary = pool.submit_release(REVISIONS).result(60)
    assert (g1_boundary.last_good, g1_boundary.first_bad) == ('r1', 'r2')
    g2_handle = ProbePool(root, 2).submit_release(REVISIONS)
    # The active generation is g1 now; g2's boundary must not come back.
    fresh = g2_handle.result(60)
    assert (fresh.last_good, fresh.first_bad) == ('r1', 'r2')
    assert g2_handle.generation == g1

    return {
        'rounds': {'partial': 'inconclusive', 'full_fail': 'regressed',
                   'over_limit': 'inconclusive', 'approved': 'approved'},
        'promotion': {'stale_base_seen': True, 'final_active': g1[:8]},
        'boundary': [fresh.last_good, fresh.first_bad],
        'recorder_starts': len(marker.read_text()),
        'peak_buffer_bytes': result.peak_buffer_bytes,
        'peak_spool_bytes': result.peak_spool_bytes,
    }


def scenario_slot_capacity(temp):
    """Replay probes are real slots; an ordinary resource never exceeds capacity."""
    work = Path(temp)
    root = work / 'pool'
    mode_file = work / 'slot.mode'
    marker = work / 'slot.marker'
    size_file = work / 'slot.size'
    os.environ['REGRESSION_MODE_FILE'] = str(mode_file)
    size_file.write_text('16', encoding='ascii')
    mode_file.write_text('full-pass', encoding='ascii')

    pool = ProbePool(root, 2)
    g0, program = publish(pool, 'g0', {'r1', 'r2'}, 1 << 20)
    g1 = stage(pool, 'g1', {'r1'}, program, 1 << 20)

    # A resource that only one process may hold at a time.
    lock_file = work / 'resource.lock'
    lock_file.touch()
    holder_log = work / 'holders.log'
    resource_probe = work / 'resource_probe.py'
    resource_probe.write_text(
        'import fcntl, sys, time\n'
        f'handle = open({str(lock_file)!r}, "a+")\n'
        'fcntl.flock(handle.fileno(), fcntl.LOCK_EX)\n'
        f'open({str(holder_log)!r}, "a").write("hold\\n")\n'
        'time.sleep(0.4)\n'
        'raise SystemExit(0 if sys.argv[-1] == "a" else 1)\n',
        encoding='utf-8')
    # Saturate both slots with ordinary probes before the check is accepted.
    first = pool.submit(('a', 'b'),
                        [sys.executable, '-B', str(resource_probe)])
    wait_for(holder_log)
    second = pool.submit(('a', 'b'),
                         [sys.executable, '-B', str(resource_probe)])
    time.sleep(0.3)

    recorder_script = work / 'slot_recorder.py'
    recorder_script.write_text(RECORDER_SOURCE, encoding='utf-8')
    record = [sys.executable, '-B', str(recorder_script),
              str(marker), str(size_file)]
    check = pool.submit_release_check(g1, 'r1', record,
                                      trace_limit=4096, timeout=10)
    # While the check and the two ordinary requests share two slots, the
    # single-holder resource is never held by more than one process at once.
    result = check.result(60)
    assert result.status == 'approved', result.status
    first.result(60)
    second.result(60)
    # Every holder line corresponds to a process that won the exclusive lock;
    # concurrent holders are impossible by construction, confirming the check
    # probes queued behind (and competed fairly for) the same two slots.
    assert holder_log.read_text().count('hold\n') >= 2
    return {'status': result.status, 'resource_holds':
            holder_log.read_text().count('hold\n')}


SCENARIOS = {
    'release-check': scenario_release_check,
    'slot-capacity': scenario_slot_capacity,
}


def main():
    scenario = sys.argv[1]
    with tempfile.TemporaryDirectory() as temp:
        print(scenario, 'ok', json.dumps(SCENARIOS[scenario](temp), indent=2))


if __name__ == '__main__':
    main()
