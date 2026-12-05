#!/usr/bin/env python3
"""Real-process acceptance scenarios for published probe releases.

    python3 -B acceptance_release.py release-flow

One process publishes release payloads, separate CI processes accept
localizations, and the probe program records the manifest value and program
version it actually ran.  The harness only trusts real process starts,
readiness files and returned values; it never sleeps in place of a
synchronisation point.
"""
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

from regression import ReleaseStorageFull, ProbePool  # noqa: E402

REVISIONS = ('r1', 'r2', 'r3', 'r4')


def wait_for(path, timeout=20.0):
    path = Path(path)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return True
        time.sleep(0.005)
    raise AssertionError(f'fixture never saw {path}')


def wait_absent(path, timeout=20.0):
    path = Path(path)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not path.exists():
            return True
        time.sleep(0.005)
    raise AssertionError(f'fixture never lost {path}')


PROGRAM_TEMPLATE = r'''
import json, os, sys, time
PROGRAM = {program!r}
LOG = {log!r}
READY = {ready!r}
PAUSE = {pause!r}
manifest = json.load(open(sys.argv[1], encoding="utf-8"))
revision = sys.argv[2]
with open(LOG, "a") as handle:
    handle.write(PROGRAM + ":" + manifest[revision] + ":" + revision + "\n")
if os.path.exists(PAUSE) and revision == "r1":
    with open(READY, "w") as handle:
        handle.write(PROGRAM + ":" + revision)
    while os.path.exists(PAUSE):
        time.sleep(0.01)
raise SystemExit(0 if manifest[revision].endswith("pass") else 1)
'''

PROGRAM_WIDTH = 6


def program_source(tag, paths):
    return PROGRAM_TEMPLATE.format(program=tag, log=paths['log'], ready=paths['ready'],
                                   pause=paths['pause']).encode('utf-8')


def manifest_bytes(tag, passing):
    values = {revision: f'{tag}-{"pass" if revision in passing else "fail"}'
              for revision in REVISIONS}
    return json.dumps(values, sort_keys=True, separators=(',', ':')).encode('utf-8')


def payloads(tag, passing, paths):
    return manifest_bytes(tag, passing), program_source(tag, paths)


class Stream:
    """A short-reading binary stream that can pause or fail inside ``read``."""

    def __init__(self, data, *, stall=None, allow=None, error=None):
        self._data = bytearray(data)
        self._stall = Path(stall) if stall else None
        self._allow = Path(allow) if allow else None
        self._error = error
        self._first = True

    def read(self, count):
        if self._first:
            self._first = False
            if self._stall is not None:
                self._stall.write_text('stalled')
                wait_for(self._allow)
            if self._error is not None:
                raise OSError(self._error)
        chunk = bytes(self._data[:count])
        del self._data[:count]
        return chunk


def publish_main(argv):
    root, limit, manifest_path, program_path = argv[0], int(argv[1]), argv[2], argv[3]
    mode = argv[4]
    stall = argv[5] if len(argv) > 5 and argv[5] else None
    allow = argv[6] if len(argv) > 6 and argv[6] else None
    manifest = Path(manifest_path).read_bytes()
    program = Path(program_path).read_bytes()
    pool = ProbePool(Path(root), 1)
    program_stream = Stream(program, stall=stall, allow=allow,
                            error='import stream failed' if mode == 'fail' else None)
    try:
        ident = pool.publish_release(io.BytesIO(manifest), program_stream,
                                     manifest_size=len(manifest),
                                     program_size=len(program), byte_limit=limit)
    except OSError as error:
        print(json.dumps({'event': 'publish-error', 'type': 'OSError',
                          'message': str(error)}), flush=True)
        return 0
    except ReleaseStorageFull as error:
        print(json.dumps({'event': 'publish-error', 'type': 'ReleaseStorageFull',
                          'message': str(error)}), flush=True)
        return 0
    print(json.dumps({'event': 'published', 'generation': ident}), flush=True)
    return 0


def caller_main(argv):
    root, mode = argv[0], argv[1]
    extra = argv[2:]
    pool = ProbePool(Path(root), 1)
    handle = pool.submit_release(REVISIONS, timeout=3)
    print(json.dumps({'event': 'submitted', 'pid': os.getpid(),
                      'generation': handle.generation}), flush=True)
    try:
        boundary = handle.result(60)
    except Exception as error:  # noqa: BLE001 - report every accepted failure
        print(json.dumps({'event': 'error', 'type': type(error).__name__,
                          'message': str(error)}), flush=True)
        return 1
    print(json.dumps({'event': 'result', 'last_good': boundary.last_good,
                      'first_bad': boundary.first_bad,
                      'generation': handle.generation}), flush=True)
    for marker in extra:
        wait_for(marker)
        again = handle.result(10)
        print(json.dumps({'event': 'result-again', 'last_good': again.last_good,
                          'first_bad': again.first_bad,
                          'generation': handle.generation}), flush=True)
    return 0


class Events:
    def __init__(self, process):
        self.process = process
        self.pending = []

    def read(self, event, timeout=60.0):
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
        raise AssertionError(f'process never reported {event!r}; stderr={stderr!r}')

    def finish(self, timeout=30.0):
        assert self.process.wait(timeout) == 0, self.process.stderr.read()


def start(script, *arguments):
    return subprocess.Popen([sys.executable, '-B', str(Path(__file__).resolve()),
                             script,
                             *[('' if item is None else str(item)) for item in arguments]],
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, start_new_session=True)


def start_publisher(root, limit, manifest_path, program_path, mode='ok', stall=None,
                    allow=None):
    return start('publish', root, limit, manifest_path, program_path, mode,
                 stall, allow)


def start_caller(root, mode, *markers):
    return start('caller', root, mode, *markers)


def read_starts(path):
    try:
        return Path(path).read_text().splitlines()
    except FileNotFoundError:
        return []


def prepare(temp):
    work = Path(temp)
    root = work / 'pool'
    paths = {
        'log': str(work / 'starts.log'),
        'ready': str(work / 'probe.ready'),
        'pause': str(work / 'probe.pause'),
        'bad-stalled': str(work / 'bad.stalled'),
        'bad-allow': str(work / 'bad.allow'),
        'g1-stalled': str(work / 'g1.stalled'),
        'g1-allow': str(work / 'g1.allow'),
        'g0-done': str(work / 'g0.done'),
        'a-recheck': str(work / 'a.recheck'),
        'd-recheck': str(work / 'd.recheck'),
        'g2-stalled': str(work / 'g2.stalled'),
        'g2-allow': str(work / 'g2.allow'),
    }
    return root, paths


G0_PASS = {'r1', 'r2'}
G1_PASS = {'r1'}
G2_PASS = {'r1', 'r2', 'r3'}


def write_payload(root, paths, tag, passing, slot):
    manifest, program = payloads(tag, passing, paths)
    manifest_path = Path(paths['slot-%s' % slot])
    manifest_path.write_bytes(manifest)
    program_path = Path(paths['program-%s' % slot])
    program_path.write_bytes(program)
    return len(manifest) + len(program)


def scenario_release_flow(temp):
    root, paths = prepare(temp)
    g0_manifest, g0_program = payloads('GEN-g0', G0_PASS, paths)
    g1_manifest, g1_program = payloads('GEN-g1', G1_PASS, paths)
    g2_manifest, g2_program = payloads('GEN-g2', G2_PASS, paths)
    assert len(g0_manifest) == len(g1_manifest) == len(g2_manifest)
    assert len(g0_program) == len(g1_program) == len(g2_program)
    pair = len(g0_manifest) + len(g0_program)
    limit = 2 * pair

    for tag, manifest, program in (('g0', g0_manifest, g0_program),
                                   ('g1', g1_manifest, g1_program),
                                   ('g2', g2_manifest, g2_program),
                                   ('bad', g1_manifest, g1_program)):
        (Path(temp) / f'manifest-{tag}').write_bytes(manifest)
        (Path(temp) / f'program-{tag}').write_bytes(program)

    admin = ProbePool(root, 1)
    g0 = admin.publish_release(io.BytesIO(g0_manifest), io.BytesIO(g0_program),
                               manifest_size=len(g0_manifest),
                               program_size=len(g0_program), byte_limit=limit)
    assert admin.active_release() == g0

    Path(paths['pause']).write_text('pause')
    caller_a = start_caller(root, 'a', paths['a-recheck'])
    events_a = Events(caller_a)
    submitted_a = events_a.read('submitted')
    assert submitted_a['generation'] == g0
    wait_for(paths['ready'])

    # In another process, start importing a replacement.  Its program stream
    # stops inside one read and only later reports a read error.
    publisher_bad = start_publisher(root, limit, Path(temp) / 'manifest-bad',
                                    Path(temp) / 'program-bad', mode='fail',
                                    stall=paths['bad-stalled'], allow=paths['bad-allow'])
    events_bad = Events(publisher_bad)
    wait_for(paths['bad-stalled'])
    assert admin.active_release() == g0
    starts_before = read_starts(paths['log'])
    time.sleep(0.3)
    assert read_starts(paths['log']) == starts_before

    caller_b = start_caller(root, 'b')
    events_b = Events(caller_b)
    submitted_b = events_b.read('submitted')
    assert submitted_b['generation'] == g0
    time.sleep(0.3)
    assert read_starts(paths['log']) == starts_before  # no probe slot yet

    Path(paths['bad-allow']).write_text('go')
    failed = events_bad.read('publish-error')
    events_bad.finish()
    assert failed['type'] == 'OSError', failed
    assert admin.active_release() == g0
    # The failed publish returns its reservation so a new one can start.
    publisher_g1 = start_publisher(root, limit, Path(temp) / 'manifest-g1',
                                   Path(temp) / 'program-g1',
                                   stall=paths['g1-stalled'], allow=paths['g1-allow'])
    events_g1 = Events(publisher_g1)
    wait_for(paths['g1-stalled'])
    assert admin.active_release() == g0

    caller_c = start_caller(root, 'c')
    events_c = Events(caller_c)
    submitted_c = events_c.read('submitted')
    assert submitted_c['generation'] == g0
    time.sleep(0.3)
    assert read_starts(paths['log']) == starts_before  # still no third probe

    Path(paths['g1-allow']).write_text('go')
    published_g1 = events_g1.read('published')
    events_g1.finish()
    g1 = published_g1['generation']
    assert admin.active_release() == g1 and g1 != g0

    # Quota holds exactly two payload pairs: the active g1 plus g0, still
    # protected by the three unfinished localizations.  g2 must be refused
    # specifically for space, before its inputs are read.
    caller_d = start_caller(root, 'd', paths['d-recheck'])
    events_d = Events(caller_d)
    submitted_d = events_d.read('submitted')
    assert submitted_d['generation'] == g1

    publisher_g2 = start_publisher(root, limit, Path(temp) / 'manifest-g2',
                                   Path(temp) / 'program-g2', mode='ok',
                                   stall=paths['g2-stalled'], allow=paths['g2-allow'])
    events_g2 = Events(publisher_g2)
    refused = events_g2.read('publish-error')
    events_g2.finish()
    assert refused['type'] == 'ReleaseStorageFull', refused
    assert not Path(paths['g2-stalled']).exists(), 'storage refusal read the input'
    assert admin.active_release() == g1

    # Both generations can still make progress: release the paused g0 probe.
    Path(paths['pause']).unlink()
    results = {}
    for name, events, pid in (('a', events_a, caller_a), ('b', events_b, caller_b),
                              ('c', events_c, caller_c)):
        results[name] = events.read('result')
        assert results[name]['generation'] == g0
        assert (results[name]['last_good'], results[name]['first_bad']) == ('r2', 'r3')
    result_d = events_d.read('result')
    assert result_d['generation'] == g1
    assert (result_d['last_good'], result_d['first_bad']) == ('r1', 'r2')

    # g0's last localization has terminated, so its storage may be reclaimed.
    # The already-terminal handle still returns its result after recheck.
    Path(paths['a-recheck']).write_text('check')
    again = events_a.read('result-again')
    assert (again['last_good'], again['first_bad']) == ('r2', 'r3')
    for process in (caller_a, caller_b, caller_c):
        process.wait(30)
        assert process.returncode == 0, process.stderr.read()

    g2 = admin.publish_release(io.BytesIO(g2_manifest), io.BytesIO(g2_program),
                               manifest_size=len(g2_manifest),
                               program_size=len(g2_program), byte_limit=limit)
    assert admin.active_release() == g2

    # The g1 handle was accepted before g2; its terminal result still holds.
    Path(paths['d-recheck']).write_text('check')
    again_d = events_d.read('result-again')
    assert again_d['generation'] == g1
    assert (again_d['last_good'], again_d['first_bad']) == ('r1', 'r2')
    caller_d.wait(30)
    assert caller_d.returncode == 0, caller_d.stderr.read()

    caller_e = start_caller(root, 'e')
    events_e = Events(caller_e)
    submitted_e = events_e.read('submitted')
    assert submitted_e['generation'] == g2
    finished_e = events_e.read('result')
    assert (finished_e['last_good'], finished_e['first_bad']) == ('r3', 'r4')
    events_e.finish()

    starts = read_starts(paths['log'])
    program_versions = {line.split(':')[0] for line in starts}
    manifest_versions = {line.split(':')[1] for line in starts}
    assert program_versions == {'GEN-g0', 'GEN-g1', 'GEN-g2'}, starts
    assert manifest_versions == {'GEN-g0-pass', 'GEN-g0-fail', 'GEN-g1-pass',
                                 'GEN-g1-fail', 'GEN-g2-pass', 'GEN-g2-fail'}, starts
    # Every g0 probe logged the g0 manifest and program, including the two
    # requests accepted while a publish was stalled.
    g0_lines = [line for line in starts if line.startswith('GEN-g0:')]
    assert len(g0_lines) >= 3 * 2, starts
    return {
        'generations': {'g0': g0[:8], 'g1': g1[:8], 'g2': g2[:8]},
        'g0_boundary': ('r2', 'r3'), 'g1_boundary': ('r1', 'r2'),
        'g2_boundary': ('r3', 'r4'),
        'starts': starts,
    }


SCENARIOS = {'release-flow': scenario_release_flow}


def main():
    if sys.argv[1:2] == ['publish']:
        raise SystemExit(publish_main(sys.argv[2:]))
    if sys.argv[1:2] == ['caller']:
        raise SystemExit(caller_main(sys.argv[2:]))
    scenario = sys.argv[1]
    with tempfile.TemporaryDirectory() as temp:
        print(scenario, 'ok', json.dumps(SCENARIOS[scenario](temp), indent=2))


if __name__ == '__main__':
    main()
