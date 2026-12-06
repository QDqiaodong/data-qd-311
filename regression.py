"""Find an adjacent pass/fail boundary using real process exit results.

``locate`` is the original single-process entry point.  ``ProbePool`` adds a
host-local pool shared by independent Python processes: probe slots, queued
probes and probe process groups are owned by a small broker process, so a
caller that disappears cannot strand a slot or leave a probe running.
"""
import fcntl
import hashlib
import json
import os
import re
import select
import shutil
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
import uuid
from array import array
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Evidence:
    revision: str
    result: str


@dataclass(frozen=True)
class LatencyResult:
    """The verdict of one paired latency stream.

    ``result`` is ``pass``, ``fail`` or ``invalid_output``; ``pairs`` and
    ``slow`` are ``None`` whenever the stream could not be trusted.  The peak
    counters cover only library-owned bytes: retained buffer/table bytes and
    the actual lengths of sample temp files in the scratch directory.
    """

    result: str
    pairs: object
    slow: object
    peak_buffer_bytes: int
    peak_scratch_bytes: int


@dataclass(frozen=True)
class LatencyObservation:
    """One latency probe attempt, retaining non-classifying outcomes too."""

    revision: str
    result: str
    pairs: object
    slow: object
    peak_buffer_bytes: int
    peak_scratch_bytes: int


@dataclass(frozen=True)
class LatencyBoundary:
    """Terminal state of a pool latency localization."""

    status: str
    last_good: object
    first_bad: object
    observations: tuple


@dataclass(frozen=True)
class Boundary:
    last_good: str
    first_bad: str
    observations: tuple


@dataclass(frozen=True)
class Rollback:
    """A retained configuration proven safe and better-ranked than every rival.

    ``kept`` is the sorted tuple of change names the rollback keeps;
    ``observations`` is the evidence the conclusion rests on, in launch order.
    """

    kept: tuple
    observations: tuple


class Inconclusive(ValueError):
    def __init__(self, message, observations):
        super().__init__(message)
        self.observations = tuple(observations)


class Cancelled(Exception):
    """A pool request was cancelled before it could produce a boundary."""

    def __init__(self, message='localization cancelled', observations=()):
        super().__init__(message)
        self.observations = tuple(observations)


class ReleaseStorageFull(RuntimeError):
    """A pool cannot retain another complete release payload."""


class ReleaseGateDenied(RuntimeError):
    """A staged release could not be promoted through the release gate.

    ``reason`` is one of ``unverified`` (the check has not reached an
    ``approved`` verdict), ``stale_base`` (the active generation changed
    since the check ran) or ``stale_candidate`` (the tested candidate is no
    longer staged).
    """

    def __init__(self, reason):
        super().__init__(f'release promotion denied: {reason}')
        self.reason = reason


class BenchUnavailable(RuntimeError):
    """A durable localization cannot take its test bench right now.

    ``reason`` is ``busy`` when the bench already hosts an unfinished
    localization or a calibration, or ``quarantined`` when a previous
    localization on that bench left an unsettled attempt that still waits for
    a calibration.
    """

    def __init__(self, bench, reason):
        super().__init__(f'test bench {bench!r} is unavailable: {reason}')
        self.bench = bench
        self.reason = reason


@dataclass(frozen=True)
class ProbeEvidence:
    """What one release-check probe actually reported.

    ``result`` is the ordinary exit classification (``pass`` / ``fail`` /
    ``exit N`` / ``timeout`` / ``launch error``); a stdout receipt over the
    1024-byte limit is additionally flagged with ``output_limit``.  Missing
    or invalid receipt fields are ``None``.
    """

    result: str
    bytes: object = None
    sha256: object = None
    output_limit: bool = False


@dataclass(frozen=True)
class ReleaseCheck:
    """The terminal verdict of one staged-release regression check."""

    status: str
    base: str
    candidate: str
    revision: str
    trace_bytes: object
    sha256: object
    control: object
    trial: object
    peak_buffer_bytes: int
    peak_spool_bytes: int


_MAX_RELEASE_DATA = 1024 * 1024
_MAX_RELEASE_LIMIT = 32 * 1024 * 1024
_MIN_RELEASE_LIMIT = 2
_RELEASE_CHUNK = 64 * 1024

# Release-check traffic bounds.  User-space copies of the recorded stream
# retained by the library (buffers waiting to be handed to a probe) total at
# most this many bytes; kernel pipe pages and the trusted commands' own
# memory are not charged.
_TRACE_BUFFER_BUDGET = 256 * 1024
# Streams no larger than this stay in memory; larger ones spill to a spool
# file so the retained user-space copies never approach the budget.
_TRACE_SPILL_THRESHOLD = 128 * 1024
_MIN_TRACE_LIMIT = 1
_MAX_TRACE_LIMIT = 16 * 1024 * 1024
_RECEIPT_MAX_BYTES = 1024
_CHECK_FINISHED_TTL = 60.0


def _trace_limit_value(value):
    if (isinstance(value, bool) or not isinstance(value, int)
            or not _MIN_TRACE_LIMIT <= value <= _MAX_TRACE_LIMIT):
        raise ValueError('trace_limit must be an integer between 1 byte and 16 MiB')
    return value


def _check_timeout_value(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        raise ValueError('release-check timeout must be a positive number of seconds')
    return float(value)


def _record_command(command):
    """The recorder is a trusted command executed exactly as supplied."""
    return _pool_command(command)


def _release_size(value, name):
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= _MAX_RELEASE_DATA:
        raise ValueError(f'{name} declared size must be an integer between 1 and 1 MiB')
    return value


def _release_limit(value):
    if (isinstance(value, bool) or not isinstance(value, int)
            or not _MIN_RELEASE_LIMIT <= value <= _MAX_RELEASE_LIMIT):
        raise ValueError('byte_limit must be an integer between 2 bytes and 32 MiB')
    return value


class _ObjectPairs(list):
    """Marks the raw key/value pairs seen only for a JSON object."""


def _decode_manifest(data, size):
    try:
        text = data.decode('utf-8')
    except UnicodeDecodeError:
        raise ValueError('release manifest must be valid UTF-8 JSON') from None
    try:
        # ``object_pairs_hook`` exposes duplicate keys, which plain ``json``
        # hides, and a dedicated marker distinguishes an object from an array
        # whose elements happen to look like key/value pairs.
        pairs = json.loads(text, object_pairs_hook=_ObjectPairs)
    except ValueError:
        raise ValueError('release manifest must be a JSON object') from None
    if not isinstance(pairs, _ObjectPairs):
        raise ValueError('release manifest must be a JSON object')
    manifest = {}
    for key, value in pairs:
        if not isinstance(key, str) or not key:
            raise ValueError('release manifest version keys must be non-empty strings')
        if key in manifest:
            raise ValueError(f'duplicate release manifest version {key!r}')
        if not isinstance(value, str):
            raise ValueError(f'release manifest value for {key!r} must be a string')
        manifest[key] = value
    if not 2 <= len(manifest) <= 128:
        raise ValueError('release manifest must contain between 2 and 128 versions')
    canonical = json.dumps(manifest, ensure_ascii=False, sort_keys=True,
                           separators=(',', ':')).encode('utf-8')
    if len(canonical) > size:
        raise ValueError('release manifest does not fit its declared size')
    return canonical, manifest


def _decode_program(data, size):
    if not data:
        raise ValueError('release program must be non-empty')
    try:
        text = data.decode('utf-8')
    except UnicodeDecodeError:
        raise ValueError('release program must be valid UTF-8 Python source') from None
    try:
        compile(text, '<release-program>', 'exec')
    except (SyntaxError, ValueError):
        raise ValueError('release program must be valid UTF-8 Python source') from None
    return data, text


def locate(revisions, command, *, timeout=3):
    """Pass the revision as the last argument to a trusted probe command."""
    revisions = tuple(revisions)
    command = tuple(command)
    if (len(revisions) < 2 or len(set(revisions)) != len(revisions)
            or any(not isinstance(rev, str) or not rev for rev in revisions) or not command):
        raise ValueError('expected distinct ordered revisions and a probe command')
    observations = []

    def probe(index):
        revision = revisions[index]
        try:
            result = subprocess.run([*command, revision], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                    stderr=subprocess.DEVNULL, timeout=timeout, check=False)
        except subprocess.TimeoutExpired:
            state = 'timeout'
        except OSError:
            state = 'launch error'
        else:
            state = {0: 'pass', 1: 'fail'}.get(result.returncode, f'exit {result.returncode}')
        observations.append(Evidence(revision, state))
        if state not in ('pass', 'fail'):
            raise Inconclusive('probe did not classify revision', observations)
        return state

    good, bad = 0, len(revisions) - 1
    if probe(good) != 'pass' or probe(bad) != 'fail':
        raise Inconclusive('endpoints must bracket a passing and failing revision', observations)
    while bad - good > 1:
        middle = (good + bad) // 2
        if probe(middle) == 'pass':
            good = middle
        else:
            bad = middle
    return Boundary(revisions[good], revisions[bad], tuple(observations))


# ---------------------------------------------------------------------------
# Paired latency streams
# ---------------------------------------------------------------------------

_LATENCY_READ_CHUNK = 32 * 1024
_LATENCY_MAX_INDEX_DIGITS = 5
_LATENCY_MAX_USEC_DIGITS = 10
_UINT32_MAX = 0xFFFFFFFF
_LATENCY_INVALID = 'invalid_output'


def _latency_int(value, name):
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f'{name} must be an integer, not a bool')
    return value


def _latency_parameters(samples, delta_us, max_slow):
    samples = _latency_int(samples, 'samples')
    delta_us = _latency_int(delta_us, 'delta_us')
    max_slow = _latency_int(max_slow, 'max_slow')
    if not 1 <= samples <= 65536:
        raise ValueError('samples must be an integer between 1 and 65536')
    if not 0 <= delta_us <= _UINT32_MAX:
        raise ValueError('delta_us must be a uint32 integer')
    if not 0 <= max_slow <= samples:
        raise ValueError('max_slow must be an integer between 0 and samples')
    return samples, delta_us, max_slow


def _latency_scratch(scratch):
    path = Path(scratch)
    try:
        if not path.is_dir() or not path.exists():
            raise ValueError('scratch must be an existing directory')
        if os.listdir(path):
            raise ValueError('scratch must be an empty directory')
    except OSError as error:
        raise ValueError('scratch must be an existing empty directory') from error
    return path


class _LatencyParser:
    """Incrementally parse one timing stream into paired uint32 sample tables.

    The stream is one ``R\\t<id>\\t<us>\\n`` / ``T\\t<id>\\t<us>\\n`` line per
    sample side.  The two ``samples``-sized tables are compact native uint32
    arrays kept in memory for the random-access, arrival-order-independent hot
    path; together with the two presence bitmaps they reach at most
    ``10 * samples`` bytes (640 KiB at the 65536 limit), inside the 768 KiB
    budget.  Once a stream is fully validated the tables are written once each
    to scratch temp files (the documented sample temp files, at most 1 MiB
    combined) and read back for pairing, so the scratch directory genuinely
    holds the measurement's sample data while it is judged.  Kernel pipe pages
    and the probe's own memory are never counted.
    """

    __slots__ = ('samples', 'delta_us', 'max_slow', 'scratch', 'r_path', 't_path',
                 'r_values', 't_values', 'buffer', 'seen_r', 'seen_t', 'done',
                 'invalid', 'peak_buffer', 'peak_scratch', 'r_count', 't_count')

    def __init__(self, samples, delta_us, max_slow, scratch):
        self.samples = samples
        self.delta_us = delta_us
        self.max_slow = max_slow
        self.scratch = scratch
        self.r_path = scratch / ('.latency-r-' + uuid.uuid4().hex + '.tmp')
        self.t_path = scratch / ('.latency-t-' + uuid.uuid4().hex + '.tmp')
        self.r_values = array('I', [0]) * samples
        self.t_values = array('I', [0]) * samples
        self.buffer = bytearray()
        self.seen_r = bytearray(samples)
        self.seen_t = bytearray(samples)
        self.done = False
        self.invalid = False
        self.peak_buffer = 0
        self.peak_scratch = 0
        self.r_count = 0
        self.t_count = 0
        self._charge()

    # -- accounting --------------------------------------------------------

    def _charge(self):
        # Two uint32 tables (8*samples), two presence bitmaps (2*samples) and
        # the single partial-line read buffer.
        retained = 10 * self.samples + len(self.buffer)
        if retained > self.peak_buffer:
            self.peak_buffer = retained

    # -- parsing -----------------------------------------------------------

    def feed(self, chunk):
        if not isinstance(chunk, bytes):
            self.invalid = True
            return
        if self.done or self.invalid or not chunk:
            return
        self.buffer.extend(chunk)
        self._charge()
        while True:
            newline = self.buffer.find(b'\n')
            if newline < 0:
                break
            line = bytes(self.buffer[:newline])
            del self.buffer[:newline + 1]
            if not self._parse_line(line):
                self.invalid = True
                self.buffer.clear()
                return
        self._charge()

    def _parse_line(self, line):
        parts = line.split(b'\t')
        if len(parts) != 3:
            return False
        kind, raw_index, raw_us = parts
        if kind not in (b'R', b'T') or not raw_index or not raw_us:
            return False
        if (len(raw_index) > _LATENCY_MAX_INDEX_DIGITS
                or len(raw_us) > _LATENCY_MAX_USEC_DIGITS):
            return False
        if not raw_index.isdigit() or not raw_us.isdigit():
            return False
        index = int(raw_index)
        if not 0 <= index < self.samples:
            return False
        value = int(raw_us)
        if value > _UINT32_MAX:
            return False
        if kind == b'R':
            if self.seen_r[index]:
                return False
            self.seen_r[index] = 1
            self.r_values[index] = value
            self.r_count += 1
        else:
            if self.seen_t[index]:
                return False
            self.seen_t[index] = 1
            self.t_values[index] = value
            self.t_count += 1
        return True

    def _write_table(self, path, values):
        payload = values.tobytes()
        fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL
                     | os.O_NOFOLLOW, 0o600)
        try:
            view = memoryview(payload)
            written = 0
            while written < len(view):
                written += os.write(fd, view[written:written + 65536])
        finally:
            os.close(fd)
        return len(payload)

    def finish(self):
        """Validate the completed stream and compute its verdict.

        EOF with a partial trailing line, a missing side for any id, an
        unexpected total count or any earlier bad line all collapse to
        ``invalid_output``.
        """
        if self.done:
            return self._result()
        self.done = True
        if self.invalid or self.buffer:
            self.invalid = True
            return self._result()
        if self.r_count != self.samples or self.t_count != self.samples:
            self.invalid = True
            return self._result()
        if 0 in self.seen_r or 0 in self.seen_t:
            self.invalid = True
            return self._result()
        # Spill both validated tables to scratch, then pair from the files so
        # the judged sample data really lives in the measurement directory.
        try:
            r_len = self._write_table(self.r_path, self.r_values)
            t_len = self._write_table(self.t_path, self.t_values)
        except OSError:
            self.cleanup()
            raise
        self.peak_scratch = r_len + t_len
        slow = 0
        try:
            # Read each spilled table back in one pass and pair the native
            # uint32 arrays, so the judged data comes from the scratch files
            # without one syscall per sample.
            with open(self.r_path, 'rb') as r_handle, \
                    open(self.t_path, 'rb') as t_handle:
                baseline = array('I')
                baseline.frombytes(r_handle.read())
                trial = array('I')
                trial.frombytes(t_handle.read())
            for index in range(self.samples):
                if trial[index] - baseline[index] > self.delta_us:
                    slow += 1
        finally:
            self.cleanup()
        result = 'fail' if slow > self.max_slow else 'pass'
        return self._result(result=result, pairs=self.samples, slow=slow)

    def cleanup(self):
        """Remove every temp file this parser owns; safe to call repeatedly."""
        for path in (self.r_path, self.t_path):
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError:
                pass

    def _result(self, result=_LATENCY_INVALID, pairs=None, slow=None):
        if result == _LATENCY_INVALID:
            self.cleanup()
        return LatencyResult(result, pairs, slow, self.peak_buffer,
                             self.peak_scratch)


def measure_latency(source, samples, delta_us, max_slow, *, scratch):
    """Pair baseline (``R``) and trial (``T``) samples of one timing stream.

    The stream is read through ``source.read(n)`` which may return short
    reads, block or raise ``OSError`` (propagated unchanged); an empty read is
    EOF.  Each side must supply exactly one uint32 microsecond value for every
    id in ``0..samples-1``, in any order.  A sample is slow when
    ``T - R > delta_us``; the measurement fails only when the slow count
    exceeds ``max_slow``.  Duplicates, missing ids, out-of-range values, bad
    lines or an incomplete trailing line all yield ``invalid_output`` with
    both counters set to ``None``.
    """
    samples, delta_us, max_slow = _latency_parameters(samples, delta_us, max_slow)
    if not callable(getattr(source, 'read', None)):
        raise ValueError('source must be a binary stream with read(n)')
    path = _latency_scratch(scratch)
    parser = _LatencyParser(samples, delta_us, max_slow, path)
    try:
        while not parser.done and not parser.invalid:
            chunk = source.read(_LATENCY_READ_CHUNK)
            if not isinstance(chunk, bytes):
                raise ValueError('source stream must yield bytes')
            if not chunk:
                break
            parser.feed(chunk)
        return parser.finish()
    except BaseException:
        parser.cleanup()
        raise


# ---------------------------------------------------------------------------
# Dependency-closed rollback planning
# ---------------------------------------------------------------------------

_ROLLBACK_MAX_NAMES = 16
_ROLLBACK_MAX_BUDGET = 128
_ROLLBACK_MAX_EVIDENCE = 128
_ROLLBACK_MAX_COST = 1000

_ROLLBACK_PASS = 'pass'
_ROLLBACK_FAIL = 'fail'


def _config_revision(kept):
    """Canonical config-JSON revision used as the probe's last argument."""
    return json.dumps(sorted(kept), separators=(',', ':'))


def _parse_config_revision(revision):
    if not isinstance(revision, str):
        raise ValueError('rollback Evidence revision must be a config JSON array')
    try:
        parsed = json.loads(revision)
    except ValueError:
        raise ValueError('rollback Evidence revision must be a config JSON array') from None
    if (not isinstance(parsed, list)
            or any(not isinstance(name, str) or not name for name in parsed)):
        raise ValueError(
            'rollback Evidence revision must be a JSON array of non-empty change names')
    return tuple(sorted(parsed))


def _normalize_deps(deps):
    if isinstance(deps, (str, bytes)) or not isinstance(deps, Mapping):
        raise ValueError('deps must map each change name to its direct prerequisite set')
    raw = list(deps.items())
    if not 1 <= len(raw) <= _ROLLBACK_MAX_NAMES:
        raise ValueError('deps must contain between 1 and 16 non-empty change names')
    normalized = {}
    for name, prerequisites in raw:
        if not isinstance(name, str) or not name:
            raise ValueError('change names must be non-empty strings')
        if name in normalized:
            raise ValueError(f'duplicate change name {name!r} in deps')
        if isinstance(prerequisites, (str, bytes, Mapping)):
            raise ValueError(f'direct prerequisites of {name!r} must be a collection of names')
        try:
            prerequisite_set = set(prerequisites)
        except TypeError:
            raise ValueError(f'direct prerequisites of {name!r} must be a collection of names') from None
        for prerequisite in prerequisite_set:
            if not isinstance(prerequisite, str) or not prerequisite:
                raise ValueError(f'prerequisite of {name!r} must be a non-empty string')
        normalized[name] = prerequisite_set
    names = tuple(sorted(normalized))
    known = set(names)
    for name, prerequisite_set in normalized.items():
        unknown = prerequisite_set - known
        if unknown:
            raise ValueError(
                f'dependency of {name!r} references unknown change {sorted(unknown)[0]!r}')
    # Cycle detection over the direct-prerequisite edges.
    state = {}

    def visit(node):
        if state.get(node) == 1:
            raise ValueError(f'deps must be a DAG; dependency cycle passes through {node!r}')
        if state.get(node) == 2:
            return
        state[node] = 1
        for prerequisite in normalized[node]:
            visit(prerequisite)
        state[node] = 2

    for name in names:
        visit(name)
    return names, normalized


def _normalize_costs(costs, names):
    if isinstance(costs, (str, bytes)) or not isinstance(costs, Mapping):
        raise ValueError('costs must map every change name to a positive removal cost')
    values = {}
    for name in names:
        if name not in costs:
            raise ValueError(f'missing removal cost for change {name!r}')
        value = costs[name]
        if (isinstance(value, bool) or not isinstance(value, int)
                or not 1 <= value <= _ROLLBACK_MAX_COST):
            raise ValueError(
                f'removal cost of {name!r} must be an integer between 1 and 1000')
        values[name] = value
    extra = set(costs) - set(names)
    if extra:
        raise ValueError(f'costs contains unknown change {sorted(extra)[0]!r}')
    return values


def _normalize_change_set(value, names, label):
    if value is None:
        return frozenset()
    if isinstance(value, str):
        items = (value,)
    else:
        try:
            items = tuple(value)
        except TypeError:
            raise ValueError(f'{label} must be a collection of known change names') from None
    known = set(names)
    result = set()
    for item in items:
        if not isinstance(item, str) or not item:
            raise ValueError(f'{label} must contain only non-empty change name strings')
        if item not in known:
            raise ValueError(f'{label} references unknown change {item!r}')
        result.add(item)
    return frozenset(result)


def _normalize_budget(budget):
    if (isinstance(budget, bool) or not isinstance(budget, int)
            or not 1 <= budget <= _ROLLBACK_MAX_BUDGET):
        raise ValueError('budget must be an integer between 1 and 128')
    return budget


def _coerce_evidence(observations):
    try:
        items = tuple(observations)
    except TypeError:
        raise ValueError('observations must be an iterable of Evidence records') from None
    evidence = []
    for item in items:
        if isinstance(item, Evidence):
            evidence.append(item)
        elif isinstance(item, (tuple, list)) and len(item) == 2:
            evidence.append(Evidence(item[0], item[1]))
        else:
            raise ValueError('rollback observations must be Evidence records')
    if len(evidence) > _ROLLBACK_MAX_EVIDENCE:
        raise ValueError(
            f'rollback review accepts at most {_ROLLBACK_MAX_EVIDENCE} Evidence records')
    return tuple(evidence)


class _RollbackProblem:
    """Normalised rollback problem with ranked configurations and proof rules."""

    def __init__(self, deps, costs, required, excluded):
        self.names, deps_normalized = _normalize_deps(deps)
        self.names_set = frozenset(self.names)
        self.costs = _normalize_costs(costs, self.names)
        self.deps = deps_normalized
        self.required = _normalize_change_set(required, self.names, 'required')
        self.excluded = _normalize_change_set(excluded, self.names, 'excluded')
        if self.required & self.excluded:
            raise ValueError('required and excluded change sets must not overlap')
        self._index = {name: index for index, name in enumerate(self.names)}
        self.dep_masks = {
            name: sum(1 << self._index[prerequisite]
                      for prerequisite in deps_normalized[name])
            for name in self.names
        }
        self.required_mask = self._mask(self.required)
        self.excluded_mask = self._mask(self.excluded)
        total_cost = sum(self.costs.values())
        # Every dependency-closed configuration over all known changes.  The
        # search may probe any of them for inference, even outside the
        # required/excluded answer constraints.
        self.all_closed = []
        # Configurations that are valid rollback answers, ranked by the total
        # cost of removing the changes not kept, then the sorted name tuple.
        self.ranked = []
        for mask in range(1 << len(self.names)):
            if not self._is_closed(mask):
                continue
            kept = tuple(self.names[index] for index in range(len(self.names))
                         if mask & (1 << index))
            kept_cost = sum(self.costs[name] for name in kept)
            rank_key = (total_cost - kept_cost, kept)
            entry = (mask, kept, rank_key)
            self.all_closed.append(entry)
            if ((mask & self.required_mask) == self.required_mask
                    and not (mask & self.excluded_mask)):
                self.ranked.append((rank_key, mask, kept))
        self.all_closed.sort(key=lambda entry: entry[2])
        self.ranked.sort(key=lambda entry: entry[0])

    def _mask(self, names):
        return sum(1 << self._index[name] for name in names)

    def mask_of(self, kept):
        return self._mask(kept)

    def _is_closed(self, mask):
        for index, name in enumerate(self.names):
            if (mask & (1 << index)) and (self.dep_masks[name] & ~mask):
                return False
        return True

    def revision(self, kept):
        return _config_revision(kept)

    def masks_from_evidence(self, observations):
        """Return (pass_masks, fail_masks) and validate every revision."""
        pass_masks = []
        fail_masks = []
        for evidence in observations:
            kept = _parse_config_revision(evidence.revision)
            unknown = [name for name in kept if name not in self.names_set]
            if unknown:
                raise ValueError(
                    f'Evidence revision references unknown change {unknown[0]!r}')
            mask = self._mask(kept)
            if evidence.result == _ROLLBACK_PASS:
                pass_masks.append(mask)
            elif evidence.result == _ROLLBACK_FAIL:
                fail_masks.append(mask)
            # Every other actual classification (exit codes, timeout, launch
            # error, ...) is retained but has no inferential force.
        return pass_masks, fail_masks

    def analyse(self, observations):
        """Return ``(Rollback or None, leader or None)``.

        The leader is the best-ranked valid configuration not yet proven
        unsafe.  A definitive answer exists exactly when that leader is also
        proven safe (every better-ranked configuration was skipped as unsafe).
        Contradictory monotone evidence raises ``ValueError``.
        """
        pass_masks, fail_masks = self.masks_from_evidence(observations)
        # A pass at P proves every subset of P safe; a fail at F proves every
        # superset of F unsafe.  The two closures collide iff F <= P.
        for pass_mask in pass_masks:
            for fail_mask in fail_masks:
                if fail_mask & ~pass_mask == 0:
                    raise ValueError(
                        'contradictory rollback evidence: a passing configuration '
                        'proves a failing one (or one of its subsets) safe')

        def proven_safe(mask):
            return any((mask & ~pass_mask) == 0 for pass_mask in pass_masks)

        def proven_unsafe(mask):
            return any((fail_mask & ~mask) == 0 for fail_mask in fail_masks)

        leader = None
        for _rank_key, mask, kept in self.ranked:
            if proven_unsafe(mask):
                continue
            if proven_safe(mask):
                return Rollback(kept, tuple(observations)), None
            leader = (mask, kept)
            break
        return None, leader

    def select_next(self, observations, tested_revisions):
        """Choose the next untested configuration that can resolve the leader."""
        _answer, leader = self.analyse(observations)
        if leader is None:
            return None
        leader_mask, leader_kept = leader
        leader_revision = self.revision(leader_kept)
        if leader_revision not in tested_revisions:
            # Ranked elimination: directly classify the best surviving rival.
            return leader_kept
        # The leader itself was already probed with a non-classifying result.
        # A pass at the smallest untested closed superset proves it safe.
        extensions = []
        for mask, kept, rank_key in self.all_closed:
            if ((leader_mask & ~mask) == 0
                    and self.revision(kept) not in tested_revisions):
                extensions.append((len(kept) - len(leader_kept), rank_key, kept))
        if extensions:
            extensions.sort(key=lambda item: (item[0], item[1]))
            return extensions[0][2]
        # Otherwise a fail at the largest untested closed subset rules the
        # leader out through the superset rule.
        subsets = []
        for mask, kept, rank_key in self.all_closed:
            if ((mask & ~leader_mask) == 0
                    and self.revision(kept) not in tested_revisions):
                subsets.append((-len(kept), rank_key, kept))
        if subsets:
            subsets.sort(key=lambda item: (item[0], item[1]))
            return subsets[0][2]
        return None


def _normalize_seed(seed, problem):
    if isinstance(seed, str):
        try:
            parsed = json.loads(seed)
        except ValueError:
            if seed in problem.names_set:
                candidate = (seed,)
            else:
                raise ValueError(
                    'seed must be a config JSON array or a collection of change names') from None
        else:
            if not isinstance(parsed, list):
                raise ValueError('seed config must be a JSON array of change names')
            candidate = tuple(parsed)
    else:
        try:
            candidate = tuple(seed)
        except TypeError:
            raise ValueError('seed must be a config collection of change names') from None
    if any(not isinstance(name, str) or not name for name in candidate):
        raise ValueError('seed config must contain only non-empty change names')
    if len(set(candidate)) != len(candidate):
        raise ValueError('seed config must not repeat change names')
    kept = tuple(sorted(candidate))
    unknown = [name for name in kept if name not in problem.names_set]
    if unknown:
        raise ValueError(f'seed references unknown change {unknown[0]!r}')
    mask = problem.mask_of(kept)
    if not problem._is_closed(mask):
        raise ValueError('seed config must be dependency-closed')
    if (mask & problem.required_mask) != problem.required_mask:
        raise ValueError('seed config must contain every required change')
    if mask & problem.excluded_mask:
        raise ValueError('seed config must avoid every excluded change')
    return kept


def plan_rollback(deps, costs, required, excluded, observations):
    """Review one rollback localization from at most 128 ``Evidence`` records.

    Returns the cheapest rank configuration whose safety is proven and whose
    every better-ranked rival is ruled out.  Raises ``ValueError`` for invalid
    or contradictory evidence and ``Inconclusive`` (a ``ValueError`` subclass)
    when the evidence does not yet establish a rollback.
    """
    problem = _RollbackProblem(deps, costs, required, excluded)
    evidence = _coerce_evidence(observations)
    answer, _leader = problem.analyse(evidence)
    if answer is not None:
        return answer
    raise Inconclusive(
        'rollback is not provable from the available evidence', evidence)


class _RollbackSearch:
    """Broker-side state machine for one ``submit_rollback`` localization."""

    def __init__(self, problem, seed, budget):
        self.problem = problem
        self.budget = budget
        self.seed = seed
        self.launches = 0
        self.tested = set()
        self.next_config = seed
        self.terminal_kind = None
        self.kept = None
        self.message = None

    def next_revision(self):
        if self.next_config is None:
            return None
        return self.problem.revision(self.next_config)

    def note_launch(self, revision):
        # Every launch attempt counts against the budget, including launches
        # that fail to spawn and probes that later time out.
        self.launches += 1
        self.tested.add(revision)
        self.next_config = None

    def advance(self, observations):
        try:
            answer, _leader = self.problem.analyse(observations)
        except ValueError as error:
            self.terminal_kind = 'contradiction'
            self.message = str(error)
            return
        if answer is not None:
            self.terminal_kind = 'rollback'
            self.kept = answer.kept
            return
        if self.launches >= self.budget:
            self.terminal_kind = 'inconclusive'
            self.message = 'rollback budget exhausted before proof was complete'
            return
        following = self.problem.select_next(observations, self.tested)
        if following is None:
            self.terminal_kind = 'inconclusive'
            self.message = 'no untested configuration can change the rollback conclusion'
            return
        self.next_config = following


# ---------------------------------------------------------------------------
# Shared pool, caller side
# ---------------------------------------------------------------------------

_MAX_SLOTS = 8
_MAX_REQUESTS = 16
_MAX_REVISIONS = 128
_MAX_COMMAND_ARGS = 32
_TERM_GRACE = 0.15
_KILL_WAIT = 5.0
_IDLE_SECONDS = 30.0
_FINISHED_TTL = 60.0

# Durable localization bounds.
_MAX_DURABLE_JOBS = 32
_DURABLE_NAME_RE = re.compile(r'[A-Za-z0-9_-]{1,64}\Z')
_LOOKUP_MAX_BYTES = 4096
# Marker observation results: a revision whose real result never reached a
# trusted 0/1 classification, kept separately from ordinary probe states.
_UNSETTLED = 'unsettled'


def _pool_revisions(revisions):
    revisions = tuple(revisions)
    if not 2 <= len(revisions) <= _MAX_REVISIONS:
        raise ValueError('expected between 2 and 128 distinct revisions')
    if len(set(revisions)) != len(revisions):
        raise ValueError('expected between 2 and 128 distinct revisions')
    if any(not isinstance(rev, str) or not rev for rev in revisions):
        raise ValueError('expected between 2 and 128 distinct revisions')
    return revisions


def _pool_command(command):
    command = tuple(command)
    if not 1 <= len(command) <= _MAX_COMMAND_ARGS:
        raise ValueError('expected between 1 and 32 probe command arguments')
    normalised = []
    for argument in command:
        if isinstance(argument, os.PathLike):
            argument = os.fspath(argument)
        if not isinstance(argument, str):
            raise ValueError('probe command arguments must be strings')
        normalised.append(argument)
    return tuple(normalised)


def _durable_name(value, label):
    """Validate a durable job or bench identifier."""
    if not isinstance(value, str) or _DURABLE_NAME_RE.fullmatch(value) is None:
        raise ValueError(
            f'{label} must be 1-64 ASCII letters, digits, underscores or hyphens')
    return value


def _durable_timeout(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        raise ValueError('durable command timeout must be a positive number')
    return float(value)


def _claim_capacity(root, slots):
    """Fix the capacity of a pool directory exactly once."""
    lock_path = root / '.capacity.lock'
    with open(lock_path, 'a+b') as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        capacity_path = root / '.capacity'
        if capacity_path.exists():
            try:
                configured = int(capacity_path.read_text(encoding='ascii').strip())
            except (OSError, ValueError):
                raise ValueError('pool directory has an invalid capacity') from None
            if configured != slots:
                raise ValueError(
                    f'pool {str(root)!r} already has {configured} slots, not {slots}')
            return
        fd = os.open(capacity_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, f'{slots}\n'.encode('ascii'))
            os.fsync(fd)
        finally:
            os.close(fd)


def _recv_json_line(sock):
    data = bytearray()
    while b'\n' not in data:
        chunk = sock.recv(65536)
        if not chunk:
            raise ConnectionError('pool broker closed the connection')
        data.extend(chunk)
        if len(data) > 1024 * 1024:
            raise ConnectionError('pool broker sent an oversized reply')
    return json.loads(bytes(data.split(b'\n', 1)[0]))


def _open_control(root):
    """Connect to the pool broker, starting one if necessary."""
    for _ in range(2):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.connect(str(root / '.control.sock'))
            return sock
        except (FileNotFoundError, ConnectionRefusedError, NotADirectoryError):
            sock.close()
        with open(root / '.start.lock', 'a+b') as startup_lock:
            fcntl.flock(startup_lock.fileno(), fcntl.LOCK_EX)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                sock.connect(str(root / '.control.sock'))
                return sock
            except (FileNotFoundError, ConnectionRefusedError, NotADirectoryError):
                sock.close()
            _spawn_broker(root)
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                try:
                    sock.connect(str(root / '.control.sock'))
                    return sock
                except (FileNotFoundError, ConnectionRefusedError, NotADirectoryError):
                    sock.close()
                    time.sleep(0.01)
            raise RuntimeError('pool broker did not become ready')
    raise RuntimeError('could not connect to pool broker')


def _spawn_broker(root):
    script = os.path.abspath(__file__)
    subprocess.Popen(
        [sys.executable, '-B', script, '--broker', str(root)],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True, close_fds=True)


def _rpc(root, message):
    sock = _open_control(root)
    try:
        sock.sendall(json.dumps(message, separators=(',', ':')).encode('utf-8') + b'\n')
        return _recv_json_line(sock)
    finally:
        sock.close()


def _storage_lock(root):
    """Cross-process lock serialising quota checks and payload writes."""
    handle = open(root / '.storage.lock', 'a+b')
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
    except OSError:
        handle.close()
        raise
    return handle


def _payload_bytes(root):
    """Quota usage of the payloads stored in a pool directory.

    Only ``gen-*`` generation directories and top-level ``manifest-*`` /
    ``program-*`` files are payloads; the pool's metadata and lock files are
    free.  Each distinct inode is charged its length exactly once, no matter
    how many names or open handles refer to the same underlying content.
    Unlinked payloads are no longer listed, so deleting a generation frees its
    space immediately while an already-open handle keeps working.
    """
    try:
        names = os.listdir(root)
    except OSError:
        return 0
    sizes = {}
    pending = [name for name in names
               if name.startswith('gen-') or name.startswith('manifest-')
               or name.startswith('program-')]
    while pending:
        name = pending.pop()
        path = root / name
        try:
            info = os.stat(path, follow_symlinks=False)
        except OSError:
            continue
        if stat.S_ISDIR(info.st_mode):
            try:
                pending.extend(os.path.join(name, entry) for entry in os.listdir(path))
            except OSError:
                pass
            continue
        if not stat.S_ISREG(info.st_mode) or info.st_size <= 0:
            continue
        sizes[(info.st_dev, info.st_ino)] = info.st_size
    return sum(sizes.values())


def _release_ident(manifest_name, manifest, program_name, program):
    """Identifier derived from the stored files and their installed names."""
    digest = hashlib.sha256()
    for name, payload, kind in ((manifest_name, manifest, b'manifest'),
                                (program_name, program, b'program')):
        digest.update(kind + b'\0' + name.encode('ascii') + b'\0')
        digest.update(payload + b'\0')
    return digest.hexdigest()


def _read_exact(source, expected):
    """Yield the declared bytes of one source stream.

    ``read(n)`` may return fewer bytes, block, or raise ``OSError``; a block
    is simply retried by the next ``read`` call and an ``OSError`` propagates
    unchanged.  Empty reads before the declared length mean the stream ended
    early; a non-empty read after it means the stream is overlong.
    """
    received = 0
    while received < expected:
        chunk = source.read(min(_RELEASE_CHUNK, expected - received))
        if not isinstance(chunk, bytes):
            raise ValueError('source stream must yield bytes')
        if not chunk:
            raise ValueError('source stream ended before the declared release size')
        if len(chunk) > expected - received:
            raise ValueError('source stream exceeds the declared release size')
        received += len(chunk)
        yield chunk
    if source.read(1):
        raise ValueError('source stream exceeds the declared release size')


def _write_all(fd, data):
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if not written:
            raise OSError('could not store release payload')
        view = view[written:]


class _ReleaseImport:
    """Receive, check and install one pair of release payloads.

    The broker grants a single-publish reservation for the declared lengths
    before any input is read.  This class then holds the cross-process storage
    lock while it drains both streams from the caller's binary streams, charging
    every chunk against the pool quota before it is stored.  On success both
    files are complete; the broker only records them as the active generation.
    """

    def __init__(self, pool, manifest, program, manifest_size, program_size, byte_limit,
                 stage=False):
        self._root = pool._root
        self._manifest_source = manifest
        self._program_source = program
        self._manifest_size = manifest_size
        self._program_size = program_size
        self._byte_limit = byte_limit
        self._stage = stage
        self._token = uuid.uuid4().hex
        self._manifest_name = 'manifest-' + uuid.uuid4().hex
        self._program_name = 'program-' + uuid.uuid4().hex
        self._declared = manifest_size + program_size
        self._written = 0
        # Bytes reserved for this import that are not yet visible on disk.  The
        # broker adds this to its own usage, so a stalled import always looks
        # reserved even before it has stored anything.
        self._inflight = self._declared
        self._manifest = None
        self._program = None
        self._ident = None

    def run(self):
        reply = _rpc(self._root, {
            'op': 'publish_start', 'token': self._token,
            'manifest_size': self._manifest_size,
            'program_size': self._program_size,
            'byte_limit': self._byte_limit,
            'owner_pid': os.getpid(),
            'manifest_name': self._manifest_name,
            'program_name': self._program_name,
            'inflight': self._declared,
            'stage': self._stage,
        })
        self._reject(reply)
        try:
            self._receive()
            completed = _rpc(self._root, {
                'op': 'publish_finish', 'token': self._token,
                'manifest_name': self._manifest_name,
                'program_name': self._program_name,
                'ident': self._ident, 'stage': self._stage,
            })
        except BaseException:
            self._abort()
            raise
        if not completed.get('ok'):
            self._abort()
            self._reject(completed)
        return self._ident

    def _reject(self, reply):
        if reply.get('ok'):
            return
        kind = reply.get('kind')
        message = reply.get('message', 'release rejected by pool')
        if kind == 'storage':
            raise ReleaseStorageFull(message)
        if kind == 'runtime':
            raise RuntimeError(message)
        raise ValueError(message)

    def _abort(self):
        """Return the reservation and drop any not-yet-installed payload."""
        try:
            reply = _rpc(self._root, {'op': 'publish_abort', 'token': self._token})
        except Exception:
            reply = {}
        if reply.get('ok') and reply.get('owned'):
            for name in (self._manifest_name, self._program_name):
                try:
                    os.unlink(self._root / name)
                except OSError:
                    pass

    def _receive(self):
        self._manifest = self._store(self._manifest_source, self._manifest_size,
                                     self._manifest_name)
        self._program = self._store(self._program_source, self._program_size,
                                    self._program_name)
        _decode_manifest(self._manifest, self._manifest_size)
        _decode_program(self._program, self._program_size)
        self._ident = _release_ident(self._manifest_name, self._manifest,
                                     self._program_name, self._program)

    def _store(self, source, expected, name):
        target = self._root / name
        data = bytearray()
        try:
            fd = os.open(str(target),
                         os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        except OSError:
            raise ValueError('could not create release payload in the pool') from None
        try:
            for chunk in _read_exact(source, expected):
                with _storage_lock(self._root):
                    # Stored bytes plus this reservation's remaining bytes.
                    if _payload_bytes(self._root) + (self._declared - self._written) > self._byte_limit:
                        raise ReleaseStorageFull('pool release storage is full')
                _write_all(fd, chunk)
                data.extend(chunk)
                self._written += len(chunk)
                self._inflight = self._declared - self._written
                _rpc(self._root, {'op': 'publish_progress', 'token': self._token,
                                  'inflight': self._inflight})
        finally:
            os.close(fd)
        return bytes(data)


class ProbePool:
    """A host-local probe pool addressed by a shared directory.

    All callers that construct ``ProbePool`` with the same directory and the
    same ``slots`` value join the same pool.  The first constructor fixes the
    capacity in the directory.
    """

    def __init__(self, root, slots):
        if isinstance(slots, bool) or not isinstance(slots, int) or not 1 <= slots <= _MAX_SLOTS:
            raise ValueError('pool slots must be an integer between 1 and 8')
        root = Path(root)
        root.mkdir(parents=True, exist_ok=True)
        root = root.resolve()
        _claim_capacity(root, slots)
        self._root = root
        self._slots = slots

    @property
    def root(self):
        return self._root

    @property
    def slots(self):
        return self._slots

    def active_release(self):
        """The identifier of the currently active release, or ``None``."""
        reply = _rpc(self._root, {'op': 'active_release'})
        if not reply.get('ok'):
            raise RuntimeError(reply.get('message', 'could not query active release'))
        return reply.get('release')

    def publish_release(self, manifest, program, *, manifest_size, program_size, byte_limit):
        """Publish one release generation and return its identifier.

        ``manifest`` and ``program`` are binary streams with ``read(n)``;
        they may return short reads, block, or raise ``OSError``.  The declared
        sizes are validated up front and reserved in the pool before any
        input is read.  On success the pair becomes the active release
        together, and the return value is unique within this pool.
        """
        manifest_size = _release_size(manifest_size, 'manifest')
        program_size = _release_size(program_size, 'program')
        byte_limit = _release_limit(byte_limit)
        # A ``str`` has no ``read``, and a text stream would hand back ``str``
        # chunks; both are rejected here rather than deep inside the import.
        if not callable(getattr(manifest, 'read', None)) or not callable(getattr(program, 'read', None)):
            raise ValueError('release inputs must be binary streams with read(n)')
        return _ReleaseImport(self, manifest, program, manifest_size, program_size,
                              byte_limit).run()

    def stage_release(self, manifest, program, *, manifest_size, program_size, byte_limit):
        """Import a candidate generation without changing the active release.

        Uses the same validation, stream draining, concurrent-import rules and
        storage quota as :meth:`publish_release`, but the imported pair is
        kept as a staged candidate: ``active_release()`` is left untouched.
        An active generation must already exist.  At most one successfully
        staged candidate exists per pool; staging a second one while the
        first remains raises ``RuntimeError``.  Returns the candidate's own
        identifier.
        """
        manifest_size = _release_size(manifest_size, 'manifest')
        program_size = _release_size(program_size, 'program')
        byte_limit = _release_limit(byte_limit)
        if not callable(getattr(manifest, 'read', None)) or not callable(getattr(program, 'read', None)):
            raise ValueError('release inputs must be binary streams with read(n)')
        return _ReleaseImport(self, manifest, program, manifest_size, program_size,
                              byte_limit, stage=True).run()

    def discard_staged(self, candidate):
        """Drop a staged candidate and return its storage quota.

        Unknown candidate identifiers raise ``ValueError``; a candidate still
        referenced by an unfinished release check raises ``RuntimeError``.
        """
        if not isinstance(candidate, str) or not candidate:
            raise ValueError('candidate must be a non-empty generation identifier')
        reply = _rpc(self._root, {'op': 'discard_staged', 'candidate': candidate})
        if reply.get('ok'):
            return None
        if reply.get('kind') == 'runtime':
            raise RuntimeError(reply.get('message', 'candidate is still in use'))
        raise ValueError(reply.get('message', 'unknown staged candidate'))

    def submit_release_check(self, candidate, revision, record, *, trace_limit, timeout=3):
        """Accept one active-vs-candidate regression check.

        The check binds the generation active at acceptance as the control
        and ``candidate`` as the trial.  The trusted ``record`` command is
        executed exactly as supplied to capture one binary trace, which is
        then replayed once through each generation's probe.  Returns a
        :class:`ReleaseCheckHandle`; invalid arguments raise ``ValueError``
        before any process starts, and capacity failures raise
        ``RuntimeError``.
        """
        record = _record_command(record)
        trace_limit = _trace_limit_value(trace_limit)
        timeout = _check_timeout_value(timeout)
        if not isinstance(candidate, str) or not candidate:
            raise ValueError('candidate must be a non-empty generation identifier')
        if not isinstance(revision, str) or not revision:
            raise ValueError('revision must be a non-empty version string')
        message = {
            'op': 'submit_release_check', 'candidate': candidate,
            'revision': revision, 'record': list(record),
            'trace_limit': trace_limit, 'timeout': timeout,
            'owner_pid': os.getpid(), 'token': uuid.uuid4().hex,
        }
        reply = _rpc(self._root, message)
        if reply.get('ok'):
            return ReleaseCheckHandle(self._root, reply['check'], message['token'])
        if reply.get('kind') == 'runtime':
            raise RuntimeError(reply.get('message', 'pool rejected the release check'))
        raise ValueError(reply.get('message', 'pool rejected the release check'))

    def submit(self, revisions, command, *, timeout=3):
        revisions = _pool_revisions(revisions)
        command = _pool_command(command)
        message = {
            'op': 'submit', 'revisions': list(revisions), 'command': list(command),
            'timeout': timeout, 'owner_pid': os.getpid(), 'cwd': os.getcwd(),
            'token': uuid.uuid4().hex,
        }
        reply = _rpc(self._root, message)
        if reply.get('ok'):
            return ProbeHandle(self._root, reply['request'], message['token'],
                               reply.get('release'))
        if reply.get('kind') == 'runtime':
            raise RuntimeError(reply.get('message', 'pool rejected the request'))
        raise ValueError(reply.get('message', 'pool rejected the request'))

    def submit_latency(self, revisions, command, *, samples, delta_us, max_slow,
                       budget, timeout=3):
        """Accept one paired-latency regression localization.

        Each trusted probe receives its revision as the last argument and must
        print an ASCII timing stream on stdout.  Only an exit 0 is judged by
        :func:`measure_latency`; non-zero exits, timeouts, launch failures and
        invalid streams are retained without inferential force.  Each version
        is attempted at most once and every launch (including failed ones)
        consumes one unit of ``budget`` (2..number of revisions).  Invalid
        arguments raise ``ValueError`` before any probe starts.
        """
        revisions = _pool_revisions(revisions)
        command = _pool_command(command)
        samples, delta_us, max_slow = _latency_parameters(samples, delta_us, max_slow)
        if isinstance(budget, bool) or not isinstance(budget, int) \
                or not 2 <= budget <= len(revisions):
            raise ValueError('budget must be an integer between 2 and the revision count')
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError('probe timeout must be a positive number')
        message = {
            'op': 'submit_latency', 'revisions': list(revisions),
            'command': list(command), 'samples': samples, 'delta_us': delta_us,
            'max_slow': max_slow, 'budget': budget, 'timeout': float(timeout),
            'owner_pid': os.getpid(), 'cwd': os.getcwd(),
            'token': uuid.uuid4().hex,
        }
        reply = _rpc(self._root, message)
        if reply.get('ok'):
            return LatencyHandle(self._root, reply['request'], message['token'])
        if reply.get('kind') == 'runtime':
            raise RuntimeError(reply.get('message', 'pool rejected the latency request'))
        raise ValueError(reply.get('message', 'pool rejected the latency request'))

    def submit_release(self, revisions, *, timeout=3):
        """Accept one localization bound to the release active right now."""
        revisions = _pool_revisions(revisions)
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError('probe timeout must be a positive number')
        message = {
            'op': 'submit_release', 'revisions': list(revisions), 'timeout': timeout,
            'owner_pid': os.getpid(), 'token': uuid.uuid4().hex,
        }
        reply = _rpc(self._root, message)
        if reply.get('ok'):
            return ProbeHandle(self._root, reply['request'], message['token'],
                               reply['release'])
        if reply.get('kind') == 'runtime':
            raise RuntimeError(reply.get('message', 'pool rejected the request'))
        raise ValueError(reply.get('message', 'pool rejected the request'))

    def submit_rollback(self, deps, costs, required, excluded, seed, command, *,
                        budget, timeout=3):
        """Locate the minimum-cost dependency-closed retained configuration.

        The first probe is always ``seed``; each configuration is probed at
        most once and every launch attempt (including failed launches and
        timeouts) consumes one unit of ``budget`` (1–128).  The trusted
        ``command`` is appended with the sorted config-JSON array as its last
        argument; exit 0 is pass, exit 1 is fail and every other real
        classification is kept without inferential force.

        Invalid arguments raise ``ValueError`` before any probe starts.  The
        returned handle uses the shared slot/FIFO machinery and its
        ``result()`` returns :class:`Rollback`, or raises ``Inconclusive``
        carrying the evidence gathered so far.
        """
        problem = _RollbackProblem(deps, costs, required, excluded)
        seed_kept = _normalize_seed(seed, problem)
        budget_value = _normalize_budget(budget)
        command = _pool_command(command)
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                or timeout <= 0):
            raise ValueError('probe timeout must be a positive number')
        message = {
            'op': 'submit_rollback',
            'deps': {name: sorted(problem.deps[name]) for name in problem.names},
            'costs': {name: problem.costs[name] for name in problem.names},
            'required': sorted(problem.required),
            'excluded': sorted(problem.excluded),
            'seed': list(seed_kept),
            'budget': budget_value,
            'command': list(command),
            'timeout': timeout,
            'owner_pid': os.getpid(), 'cwd': os.getcwd(),
            'token': uuid.uuid4().hex,
        }
        reply = _rpc(self._root, message)
        if reply.get('ok'):
            return ProbeHandle(self._root, reply['request'], message['token'])
        if reply.get('kind') == 'runtime':
            raise RuntimeError(reply.get('message', 'pool rejected the rollback request'))
        raise ValueError(reply.get('message', 'pool rejected the rollback request'))

    def submit_durable(self, job, bench, revisions, command, lookup, *, timeout=3):
        """Accept (or re-open) one durable version localization.

        The localization is persisted in the pool directory: a caller exiting
        after acceptance never cancels it, and a hard-killed broker can be
        replaced by another process that takes the same ``job`` back over via
        :meth:`open_durable`.  Re-submitting an existing ``job`` with the same
        parameters returns the original localization; different parameters for
        the same ``job`` raise ``ValueError``.  A pool keeps at most 32
        distinct jobs, including finished ones.

        The trusted ``command`` and ``lookup`` each run with their own positive
        ``timeout``; ``command`` receives the revision as its last argument,
        while ``lookup`` receives an attempt id.  Both run through the same
        slots and FIFO as ordinary probes.
        """
        job = _durable_name(job, 'job')
        bench = _durable_name(bench, 'bench')
        revisions = _pool_revisions(revisions)
        command = _pool_command(command)
        lookup = _pool_command(lookup)
        timeout = _durable_timeout(timeout)
        message = {
            'op': 'submit_durable', 'job': job, 'bench': bench,
            'revisions': list(revisions), 'command': list(command),
            'lookup': list(lookup), 'timeout': timeout,
            'owner_pid': os.getpid(), 'cwd': os.getcwd(),
            'token': uuid.uuid4().hex,
        }
        reply = _rpc(self._root, message)
        if reply.get('ok'):
            return DurableHandle(self._root, job, message['token'])
        kind = reply.get('kind')
        if kind == 'bench':
            raise BenchUnavailable(bench, reply.get('reason', 'busy'))
        if kind == 'runtime':
            raise RuntimeError(reply.get('message', 'pool rejected the durable request'))
        raise ValueError(reply.get('message', 'pool rejected the durable request'))

    def open_durable(self, job):
        """Re-open a previously accepted durable localization from any process."""
        job = _durable_name(job, 'job')
        reply = _rpc(self._root, {
            'op': 'open_durable', 'job': job,
            'owner_pid': os.getpid(), 'token': uuid.uuid4().hex,
        })
        if reply.get('ok'):
            return DurableHandle(self._root, job, reply['token'])
        raise ValueError(reply.get('message', 'unknown durable localization job'))

    def recover_bench(self, bench, job, calibration, *, timeout=3):
        """Calibrate a quarantined test bench and, on success, release it.

        The trusted ``calibration`` command runs exactly as supplied with
        ``REGRESSION_BENCH`` in its environment, sharing ordinary probe slots
        and the FIFO.  Only the ``job`` whose unsettled attempt caused the
        current quarantine is accepted; an already-running calibration reports
        :class:`BenchUnavailable` with reason ``busy``.  Returns ``True`` only
        when the command exits 0 after the bench has been fully cleaned,
        leaving quarantine; every other real result returns ``False`` and
        keeps the bench quarantined so the call can be retried.
        """
        bench = _durable_name(bench, 'bench')
        job = _durable_name(job, 'job')
        calibration = _pool_command(calibration)
        timeout = _durable_timeout(timeout)
        message = {
            'op': 'recover_bench', 'bench': bench, 'job': job,
            'calibration': list(calibration), 'timeout': timeout,
            'owner_pid': os.getpid(), 'token': uuid.uuid4().hex,
        }
        reply = _rpc(self._root, message)
        if not reply.get('ok'):
            kind = reply.get('kind')
            if kind == 'bench':
                raise BenchUnavailable(bench, reply.get('reason', 'busy'))
            if kind == 'runtime':
                raise RuntimeError(reply.get('message', 'bench recovery failed'))
            raise ValueError(reply.get('message', 'bench recovery failed'))
        # The calibration runs through the ordinary FIFO; block on the broker
        # until it reaches a terminal verdict instead of polling a record the
        # broker may already have cleared.
        deadline = time.monotonic() + timeout + 30.0
        while True:
            status = _rpc(self._root, {
                'op': 'recover_status', 'bench': bench, 'token': message['token'],
                'wait_timeout': max(0.1, min(5.0, deadline - time.monotonic())),
            })
            if not status.get('ok'):
                if status.get('kind') == 'bench':
                    raise BenchUnavailable(bench, status.get('reason', 'busy'))
                raise RuntimeError(status.get('message', 'bench recovery failed'))
            if status.get('finished'):
                return bool(status.get('success'))
            if time.monotonic() >= deadline:
                raise TimeoutError('timed out waiting for bench calibration')


class ProbeHandle:
    """An independent handle for one accepted localization request."""

    def __init__(self, root, request_id, token, generation=None):
        self._root = root
        self._request_id = request_id
        self._token = token
        self._generation = generation

    @property
    def generation(self):
        """The active release identifier when this request was accepted."""
        return self._generation

    def __repr__(self):
        return f'ProbeHandle({self._request_id!r})'

    def result(self, wait_timeout=None):
        reply = _rpc(self._root, {
            'op': 'result', 'request': self._request_id, 'token': self._token,
            'wait_timeout': wait_timeout,
        })
        if not reply.get('ok'):
            if reply.get('kind') == 'wait_timeout':
                raise TimeoutError('timed out waiting for localization result')
            raise RuntimeError(reply.get('message', 'localization request failed'))
        observations = tuple(Evidence(*item) for item in reply.get('observations', ()))
        kind = reply.get('kind')
        if kind == 'boundary':
            return Boundary(reply['last_good'], reply['first_bad'], observations)
        if kind == 'rollback':
            return Rollback(tuple(reply.get('kept', ())), observations)
        if kind == 'contradiction':
            raise ValueError(reply.get('message', 'contradictory rollback evidence'))
        if kind == 'inconclusive':
            raise Inconclusive(reply['message'], observations)
        if kind == 'cancelled':
            raise Cancelled('localization cancelled', observations)
        raise RuntimeError(f'unknown pool result {kind!r}')

    def cancel(self):
        reply = _rpc(self._root, {
            'op': 'cancel', 'request': self._request_id, 'token': self._token,
        })
        if not reply.get('ok'):
            raise RuntimeError(reply.get('message', 'could not cancel request'))
        return bool(reply.get('accepted'))


class LatencyHandle:
    """Handle for one paired-latency localization request."""

    def __init__(self, root, request_id, token):
        self._root = root
        self._request_id = request_id
        self._token = token

    def __repr__(self):
        return f'LatencyHandle({self._request_id!r})'

    def result(self, wait_timeout=None):
        reply = _rpc(self._root, {
            'op': 'result', 'request': self._request_id, 'token': self._token,
            'wait_timeout': wait_timeout,
        })
        if not reply.get('ok'):
            if reply.get('kind') == 'wait_timeout':
                raise TimeoutError('timed out waiting for latency localization result')
            raise RuntimeError(reply.get('message', 'latency localization failed'))
        observations = tuple(
            LatencyObservation(item['revision'], item['result'], item.get('pairs'),
                               item.get('slow'), item.get('peak_buffer_bytes', 0),
                               item.get('peak_scratch_bytes', 0))
            for item in reply.get('observations', ()))
        kind = reply.get('kind')
        if kind in ('latency_boundary', 'latency_inconclusive', 'cancelled'):
            last_good = reply.get('last_good')
            first_bad = reply.get('first_bad')
            if kind == 'cancelled':
                raise Cancelled('latency localization cancelled', observations)
            return LatencyBoundary(
                'located' if kind == 'latency_boundary' else 'inconclusive',
                last_good, first_bad, observations)
        raise RuntimeError(f'unknown pool result {kind!r}')

    def cancel(self):
        reply = _rpc(self._root, {
            'op': 'cancel', 'request': self._request_id, 'token': self._token,
        })
        if not reply.get('ok'):
            raise RuntimeError(reply.get('message', 'could not cancel request'))
        return bool(reply.get('accepted'))


class DurableHandle:
    """Handle for one durable, broker-restart-proof version localization."""

    def __init__(self, root, job, token):
        self._root = root
        self._job = job
        self._token = token

    @property
    def job(self):
        return self._job

    def __repr__(self):
        return f'DurableHandle({self._job!r})'

    def result(self, wait_timeout=None):
        reply = _rpc(self._root, {
            'op': 'durable_result', 'job': self._job, 'token': self._token,
            'wait_timeout': wait_timeout,
        })
        if not reply.get('ok'):
            if reply.get('kind') == 'wait_timeout':
                raise TimeoutError('timed out waiting for durable localization result')
            if reply.get('kind') == 'value':
                raise ValueError(reply.get('message', 'unknown durable localization job'))
            raise RuntimeError(reply.get('message', 'durable localization failed'))
        observations = tuple(Evidence(*item) for item in reply.get('observations', ()))
        kind = reply.get('kind')
        if kind == 'boundary':
            return Boundary(reply['last_good'], reply['first_bad'], observations)
        if kind == 'inconclusive':
            raise Inconclusive(reply['message'], observations)
        raise RuntimeError(f'unknown durable result {kind!r}')


class ReleaseCheckHandle:
    """Handle for one accepted staged-release regression check."""

    def __init__(self, root, check_id, token):
        self._root = root
        self._check_id = check_id
        self._token = token

    def __repr__(self):
        return f'ReleaseCheckHandle({self._check_id!r})'

    def result(self, wait_timeout=None):
        reply = _rpc(self._root, {
            'op': 'check_result', 'check': self._check_id, 'token': self._token,
            'wait_timeout': wait_timeout,
        })
        if not reply.get('ok'):
            if reply.get('kind') == 'wait_timeout':
                raise TimeoutError('timed out waiting for release-check result')
            raise RuntimeError(reply.get('message', 'release check failed'))
        if reply.get('kind') == 'cancelled':
            raise Cancelled('release check cancelled')
        control = self._evidence(reply.get('control'))
        trial = self._evidence(reply.get('trial'))
        return ReleaseCheck(
            status=reply['status'], base=reply['base'], candidate=reply['candidate'],
            revision=reply['revision'], trace_bytes=reply.get('trace_bytes'),
            sha256=reply.get('sha256'), control=control, trial=trial,
            peak_buffer_bytes=reply.get('peak_buffer_bytes', 0),
            peak_spool_bytes=reply.get('peak_spool_bytes', 0))

    @staticmethod
    def _evidence(item):
        if not isinstance(item, dict):
            return None
        return ProbeEvidence(result=item.get('result'), bytes=item.get('bytes'),
                             sha256=item.get('sha256'),
                             output_limit=bool(item.get('output_limit')))

    def cancel(self):
        reply = _rpc(self._root, {
            'op': 'check_cancel', 'check': self._check_id, 'token': self._token,
        })
        if not reply.get('ok'):
            raise RuntimeError(reply.get('message', 'could not cancel release check'))
        return bool(reply.get('accepted'))

    def promote(self):
        """Ask the pool to switch the active release to the tested candidate."""
        reply = _rpc(self._root, {
            'op': 'promote', 'check': self._check_id, 'token': self._token,
        })
        if reply.get('ok'):
            return reply.get('release')
        if reply.get('kind') == 'gate':
            raise ReleaseGateDenied(reply.get('reason', 'unverified'))
        raise RuntimeError(reply.get('message', 'release promotion failed'))


# ---------------------------------------------------------------------------
# Shared pool, broker side
# ---------------------------------------------------------------------------

_ZOMBIE_STATES = {'Z', 'X', 'x'}


def _proc_info(pid, proc_root):
    try:
        text = (proc_root / str(pid) / 'stat').read_text(encoding='ascii')
    except (OSError, UnicodeDecodeError):
        return None
    end = text.rfind(')')
    if end < 0:
        return None
    fields = text[end + 2:].split()
    if len(fields) < 3:
        return None
    try:
        return fields[0], int(fields[1]), int(fields[2]), int(fields[3])
    except ValueError:
        return None


def _running_state(info):
    return info is not None and info[0] not in _ZOMBIE_STATES


def _proc_table(proc_root):
    table = {}
    try:
        names = os.listdir(proc_root)
    except OSError:
        return table
    for name in names:
        if name.isdigit():
            pid = int(name)
            info = _proc_info(pid, proc_root)
            if info is not None:
                table[pid] = info
    return table


def _group_members(leader, table):
    """Processes still in the probe's process group and session."""
    members = set()
    for pid, (state, _ppid, pgrp, session) in table.items():
        if state in _ZOMBIE_STATES:
            continue
        if pgrp == leader and session == leader:
            members.add(pid)
    return members


class _Probe:
    __slots__ = ('request', 'revision', 'index', 'process', 'leader', 'started', 'deadline',
                 'phase', 'status', 'reason', 'term_deadline', 'kill_deadline', 'abandoned',
                 'check', 'side', 'stdout_buf', 'output_limit', 'stdio_done', 'stdin_view',
                 'stdin_file', 'durable', 'djob', 'dbench', 'attempt', 'adopted',
                 'latency_parser')

    def __init__(self, request, revision, index, process, started, deadline,
                 check=None, side=None, durable=None, djob=None, dbench=None,
                 attempt=None, adopted=False, latency_parser=None):
        self.request = request
        self.revision = revision
        self.index = index
        self.process = process
        self.leader = process.pid
        self.started = started
        self.deadline = deadline
        self.phase = 'running'
        self.status = None
        self.reason = None
        self.term_deadline = None
        self.kill_deadline = None
        self.abandoned = False
        # Release-check probes occupy an ordinary slot but belong to a check.
        self.check = check
        self.side = side
        # Durable localization probes (``dexec`` / ``dlook``) and bench
        # calibration probes (``dcal``) share the same slots and FIFO.
        self.durable = durable
        self.djob = djob
        self.dbench = dbench
        self.attempt = attempt
        self.adopted = adopted
        # A latency probe streams its timing data straight into this parser;
        # the raw stream is never retained.
        self.latency_parser = latency_parser
        self.stdout_buf = bytearray() if check is not None or durable == 'dlook' else None
        self.output_limit = False
        self.stdio_done = check is None and durable != 'dlook' and latency_parser is None
        self.stdin_view = None
        self.stdin_file = None


class _AdoptedProcess:
    """Minimal stand-in for a durable child process orphaned by a hard kill.

    The original broker died before classifying the child, so its exit code is
    unknowable: only its process group membership matters while the broker
    cleans the bench.  ``poll`` stays ``None`` while group members remain and
    reports a synthetic failure once the group is gone, which durable
    finalisation always treats as an unclassified attempt.
    """

    def __init__(self, pid):
        self.pid = pid
        self.returncode = None

    def poll(self):
        return self.returncode


class _Recorder:
    """The single recording process of a release check.

    Recorders never occupy a test-resource slot: only the two replay probes
    do.  They still run in their own process group so the broker can reap
    them on timeout, over-limit reads, cancellation or owner loss.
    """

    __slots__ = ('check', 'process', 'leader', 'started', 'deadline', 'phase',
                 'status', 'reason', 'term_deadline', 'kill_deadline', 'stdout_done')

    def __init__(self, check, process, started, deadline):
        self.check = check
        self.process = process
        self.leader = process.pid
        self.started = started
        self.deadline = deadline
        self.phase = 'running'
        self.status = None
        self.reason = None
        self.term_deadline = None
        self.kill_deadline = None
        self.stdout_done = False


class _TraceStore:
    """Retains the one recorded stream and accounts every library copy.

    Small streams stay in a single in-memory buffer; larger streams spill to
    one spool file so the total user-space bytes the library retains never
    approach the 256 KiB budget (kernel pipe pages and the trusted commands'
    own memory are not counted).  The spool holds at most ``trace_limit``
    bytes: the byte that crosses the limit is refused.
    """

    def __init__(self, limit, spool_dir):
        self.limit = limit
        self.spool_dir = spool_dir
        self.memory = bytearray()
        self.spool_path = None
        self.spool_fd = None
        self.total = 0
        self.sha = hashlib.sha256()
        self.over_limit = False
        self.peak_buffer = 0
        self.peak_spool = 0

    def _charge(self, chunk_len):
        retained = len(self.memory) + chunk_len
        if retained > self.peak_buffer:
            self.peak_buffer = retained

    def handle(self, chunk):
        """Absorb one recorder chunk; return False once the limit is crossed."""
        if self.over_limit:
            return False
        if self.total + len(chunk) > self.limit:
            # The stream crossed trace_limit: keep draining the pipe (the
            # caller discards further bytes) but retain nothing more.
            self.over_limit = True
            self._charge(0)
            return False
        self.total += len(chunk)
        self.sha.update(chunk)
        if self.spool_fd is None and self.total <= _TRACE_SPILL_THRESHOLD:
            self._charge(len(chunk))
            self.memory.extend(chunk)
            if self.total > _TRACE_SPILL_THRESHOLD:
                self._spill()
            return True
        if self.spool_fd is None:
            self._spill()
        # The chunk itself is the only transient user-space copy; it is
        # written straight to the spool and never retained.
        self._charge(len(chunk))
        os.write(self.spool_fd, chunk)
        self.peak_spool = self.total
        return True

    def _spill(self):
        path = self.spool_dir / ('trace-' + uuid.uuid4().hex + '.bin')
        fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        self.spool_path = path
        self.spool_fd = fd
        if self.memory:
            os.write(fd, self.memory)
            self.peak_spool = len(self.memory)
            self.memory.clear()

    def finish(self):
        if self.spool_fd is not None:
            os.fsync(self.spool_fd)
            os.close(self.spool_fd)
            self.spool_fd = None

    def cleanup(self):
        if self.spool_fd is not None:
            try:
                os.close(self.spool_fd)
            except OSError:
                pass
            self.spool_fd = None
        if self.spool_path is not None:
            try:
                os.unlink(self.spool_path)
            except OSError:
                pass
            self.spool_path = None
        self.memory.clear()


class _ReleaseCheck:
    """Broker-side state machine for one staged-release regression check."""

    __slots__ = ('id', 'token', 'owner_pid', 'base', 'candidate', 'base_source',
                 'candidate_source', 'revision', 'timeout', 'trace_limit', 'recorder',
                 'trace', 'phase', 'cancelled', 'terminal', 'status', 'finished_at',
                 'condition', 'sides', 'launched', 'probes', 'evidence', 'recording_valid',
                 'spool_dir', 'promoted')

    def __init__(self, check_id, token, owner_pid, base, candidate, base_source,
                 candidate_source, revision, timeout, trace_limit, spool_dir):
        self.id = check_id
        self.token = token
        self.owner_pid = owner_pid
        self.base = base
        self.candidate = candidate
        self.base_source = base_source
        self.candidate_source = candidate_source
        self.revision = revision
        self.timeout = timeout
        self.trace_limit = trace_limit
        self.recorder = None
        self.trace = _TraceStore(trace_limit, spool_dir)
        self.spool_dir = spool_dir
        # recording -> probing -> terminal; a check never replays before the
        # single recording has terminated, so every probe gets the full trace.
        self.phase = 'recording'
        self.cancelled = False
        self.terminal = False
        self.status = None
        self.finished_at = None
        self.condition = threading.Condition()
        self.sides = ['control', 'trial']
        self.launched = set()
        self.probes = {}
        self.evidence = {'control': None, 'trial': None}
        self.recording_valid = False
        self.promoted = False

    def source_of(self, side):
        return self.base_source if side == 'control' else self.candidate_source

    def take_side(self, side):
        if side in self.sides:
            self.sides.remove(side)


def _atomic_bytes(path, data):
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    fd = os.open(str(temporary), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        _write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(temporary, path)


def _atomic_text(path, text):
    _atomic_bytes(path, text.encode('utf-8'))


class _Request:
    __slots__ = ('id', 'token', 'revisions', 'command', 'timeout', 'owner_pid', 'cwd',
                 'observations', 'good', 'bad', 'awaiting', 'probe', 'pending',
                 'cancelled', 'terminal', 'kind', 'message', 'finished_at', 'condition',
                 'release', 'source', 'rollback', 'kept', 'latency', 'latency_dir')

    def __init__(self, request_id, token, revisions, command, timeout, owner_pid, cwd,
                 release=None, generation=None, rollback=None, latency=None,
                 latency_dir=None):
        self.id = request_id
        self.token = token
        self.revisions = revisions
        self.command = command
        self.timeout = timeout
        self.owner_pid = owner_pid
        self.cwd = cwd
        self.release = release          # bound generation, or None for a legacy request
        self.source = generation        # resolved payload directory of that generation
        self.observations = []
        self.good = 0
        self.bad = len(revisions) - 1
        self.awaiting = 'left'
        self.probe = None
        self.pending = True
        self.cancelled = False
        self.terminal = False
        self.kind = None
        self.message = None
        self.finished_at = None
        self.condition = threading.Condition()
        self.rollback = rollback        # _RollbackSearch for rollback requests
        self.kept = None                # delivered Rollback.kept for rollback requests
        self.latency = latency          # _LatencySearch for latency localizations
        self.latency_dir = latency_dir  # per-request measurement working directory


class _LatencySearch:
    """Broker-side state machine for one ``submit_latency`` localization.

    Bracket the series first (left endpoint, then right endpoint).  A
    non-classifying observation (a non-zero exit, timeout, launch error or
    invalid timing stream) has no inferential force: it cannot serve as a
    boundary and cannot stop the search while budget and untested versions
    remain.  Once a pass/fail bracket is proven, the next probe is the untested
    version closest to the midpoint of the proven interval, preferring the
    earlier version on a tie.
    """

    __slots__ = ('revisions', 'samples', 'delta_us', 'max_slow', 'budget',
                 'launches', 'tested', 'good', 'bad', 'bracket', 'terminal_kind',
                 'message')

    def __init__(self, revisions, samples, delta_us, max_slow, budget):
        self.revisions = tuple(revisions)
        self.samples = samples
        self.delta_us = delta_us
        self.max_slow = max_slow
        self.budget = budget
        self.launches = 0
        self.tested = set()
        self.good = None
        self.bad = None
        # 'left' -> 'right' -> 'search'; a neutral endpoint result keeps the
        # same phase so it is simply retried at a different queued probe.
        self.bracket = 'left'
        self.terminal_kind = None
        self.message = None

    def note_launch(self, revision):
        # Every launch attempt counts, including failed launches, and a
        # revision is never attempted twice.
        self.launches += 1
        self.tested.add(revision)

    def next_revision(self):
        if self.terminal_kind is not None:
            return None
        if self.bracket == 'left':
            revision = self._untested_endpoint(0)
            if revision is not None:
                return revision
            # The left endpoint was used without proving a pass; keep probing
            # other versions rather than stop while budget remains.
            return self._any_untested()
        if self.bracket == 'right':
            revision = self._untested_endpoint(len(self.revisions) - 1)
            if revision is not None:
                return revision
            return self._any_untested()
        if self.good is None or self.bad is None or self.bad - self.good <= 1:
            return None
        midpoint = (self.good + self.bad) / 2
        # Every untested version strictly inside the proven interval is
        # eligible; the current ``bad`` index already carries a proven fail and
        # is therefore never a candidate.
        candidates = [index for index in range(self.good + 1, self.bad)
                      if self.revisions[index] not in self.tested]
        if not candidates:
            return None
        nearest = min(candidates, key=lambda index: (abs(index - midpoint), index))
        return self.revisions[nearest]

    def _any_untested(self):
        for index, revision in enumerate(self.revisions):
            if revision not in self.tested:
                return revision
        return None

    def _untested_endpoint(self, index):
        revision = self.revisions[index]
        if revision in self.tested:
            return None
        return revision

    def record(self, revision, result):
        """Apply one observation; return the request's terminal kind or None."""
        if self.terminal_kind is not None:
            return self.terminal_kind
        if result not in ('pass', 'fail'):
            return self._after_neutral()
        index = self.revisions.index(revision)
        if self.bracket == 'left':
            if result != 'pass':
                # A failing left endpoint cannot establish the bracket, but the
                # run still only ends when budget or testable versions run out.
                return self._check_exhausted()
            self.good = index
            self.bracket = 'right'
        elif self.bracket == 'right':
            if result != 'fail':
                return self._check_exhausted()
            self.bad = index
            self.bracket = 'search'
            if self.bad - self.good <= 1:
                self.terminal_kind = 'latency_boundary'
                return self.terminal_kind
        else:
            if result == 'pass':
                self.good = index
            else:
                self.bad = index
            if self.bad - self.good <= 1:
                self.terminal_kind = 'latency_boundary'
                return self.terminal_kind
        return self._check_exhausted()

    def _after_neutral(self):
        """A neutral observation never moves a boundary nor ends the search.

        Endpoint or interior, an ``exit N`` / timeout / launch error / invalid
        stream simply leaves the proven interval untouched; the run continues
        with another untested version until the budget is spent or no testable
        version remains, and only then reports the narrowest proven interval
        (or no bounds when a bracket was never established).
        """
        return self._check_exhausted()

    def _check_exhausted(self):
        if self.launches >= self.budget or self.next_revision() is None:
            if self.good is not None and self.bad is not None:
                if self.bad - self.good <= 1:
                    self.terminal_kind = 'latency_boundary'
                else:
                    self.terminal_kind = 'latency_inconclusive'
                    self.message = 'latency budget exhausted before the boundary was adjacent'
            else:
                self.terminal_kind = 'latency_inconclusive'
                self.message = 'endpoints never produced a pass then a fail'
            return self.terminal_kind
        return None


class _DurableJob:
    """Broker-side, restart-persisted state machine of one durable localization."""

    __slots__ = ('job', 'bench', 'revisions', 'command', 'lookup', 'timeout', 'cwd',
                 'tokens', 'observations', 'attempts', 'good', 'bad', 'awaiting',
                 'terminal', 'kind', 'message', 'condition', 'path')

    def __init__(self, job, bench, revisions, command, lookup, timeout, cwd, path):
        self.job = job
        self.bench = bench
        self.revisions = tuple(revisions)
        self.command = tuple(command)
        self.lookup = tuple(lookup)
        self.timeout = timeout
        self.cwd = cwd
        # Every open handle (including each cross-process re-open) is allowed
        # to observe the terminal result.
        self.tokens = set()
        # list[Evidence]
        self.observations = []
        # revision -> attempt record dict (persisted alongside the job)
        self.attempts = {}
        self.good = 0
        self.bad = len(self.revisions) - 1
        self.awaiting = 'left'
        self.terminal = False
        self.kind = None
        self.message = None
        self.condition = threading.Condition()
        self.path = path

    def to_record(self):
        return {
            'job': self.job, 'bench': self.bench,
            'revisions': list(self.revisions), 'command': list(self.command),
            'lookup': list(self.lookup), 'timeout': self.timeout, 'cwd': self.cwd,
            'tokens': sorted(self.tokens),
            'observations': [[item.revision, item.result] for item in self.observations],
            'attempts': self.attempts, 'good': self.good, 'bad': self.bad,
            'awaiting': self.awaiting, 'terminal': self.terminal,
            'kind': self.kind, 'message': self.message,
        }

    @classmethod
    def from_record(cls, record, path):
        job = cls(
            record['job'], record['bench'], tuple(record['revisions']),
            tuple(record['command']), tuple(record['lookup']),
            float(record['timeout']), record.get('cwd') or str(path.parent),
            path)
        job.tokens = set(record.get('tokens', ()))
        job.observations = [Evidence(*item) for item in record.get('observations', ())]
        job.attempts = {key: dict(value) for key, value in record.get('attempts', {}).items()}
        job.good = int(record.get('good', 0))
        job.bad = int(record.get('bad', len(job.revisions) - 1))
        job.awaiting = record.get('awaiting', 'left')
        job.terminal = bool(record.get('terminal'))
        job.kind = record.get('kind')
        job.message = record.get('message')
        return job

    def fingerprint(self):
        """Canonical parameter set a re-submission must match exactly."""
        return {
            'bench': self.bench, 'revisions': list(self.revisions),
            'command': list(self.command), 'lookup': list(self.lookup),
            'timeout': self.timeout,
        }

    def next_revision(self):
        if self.awaiting == 'left':
            return self.revisions[self.good]
        if self.awaiting == 'right':
            return self.revisions[self.bad]
        if self.awaiting == 'search' and self.bad - self.good > 1:
            return self.revisions[(self.good + self.bad) // 2]
        return None


class _DurableBench:
    """Per-test-bench exclusivity and quarantine bookkeeping."""

    __slots__ = ('bench', 'quarantine', 'calibration', 'path', 'condition',
                 'last_verdict')

    def __init__(self, bench, path):
        self.bench = bench
        # None, or the job whose unsettled attempt locked the bench down.
        self.quarantine = None
        # Persisted only while a calibration is in flight; a hard kill leaves
        # it behind so restart knows none of its verdicts are confirmed.
        self.calibration = None
        self.path = path
        self.condition = threading.Condition()
        # In-memory only: (token, 'success'/'failure') of the latest finished
        # calibration, so its single waiter can collect the verdict after the
        # persisted slot has already been released for retries.
        self.last_verdict = None

    def to_record(self):
        return {'bench': self.bench, 'quarantine': self.quarantine,
                'calibration': self.calibration}

    @classmethod
    def from_record(cls, record, path):
        bench = cls(record['bench'], path)
        bench.quarantine = record.get('quarantine')
        bench.calibration = record.get('calibration')
        return bench


class _Broker:
    def __init__(self, root, slots):
        self.root = root
        self.proc_root = Path('/proc')
        self.slots = slots
        self.requests = {}
        self.order = 0
        self.queue = deque()
        self.probes = []
        # Check state is in-memory only; sweep any trace spool a previous
        # broker was hard-killed before it could remove.
        self._sweep_orphan_checks()
        self.generations = {item['ident']: item for item in self._load_generations()}
        self.active = self._load_active()
        if self.active not in self.generations:
            self.active = None
        self.limit = self._load_limit()
        self.source = None
        self.publishing = None
        # Release-check machinery.  Check state lives only in the live broker:
        # handles need not survive a service restart.
        self.checks = {}
        self.recorders = []
        # Durable localization state lives on disk and survives a SIGKILL.
        self.durable_dir = self.root / 'durable'
        self.durable_jobs = {}
        self.durable_benches = {}
        self._load_durable()
        self.server = None
        self._recover_durable()

    # -- persisted release state -------------------------------------------

    def _sweep_orphan_checks(self):
        try:
            names = os.listdir(self.root)
        except OSError:
            return
        for name in names:
            if name.startswith('check-') or name.startswith('latency-'):
                shutil.rmtree(self.root / name, ignore_errors=True)

    # -- durable localization persistence ----------------------------------

    def _durable_job_path(self, job):
        return self.durable_dir / 'jobs' / (job + '.json')

    def _durable_bench_path(self, bench):
        return self.durable_dir / 'benches' / (bench + '.json')

    def _load_durable(self):
        jobs_dir = self.durable_dir / 'jobs'
        benches_dir = self.durable_dir / 'benches'
        try:
            job_names = sorted(os.listdir(jobs_dir))
        except OSError:
            job_names = []
        for name in job_names:
            if not name.endswith('.json'):
                continue
            path = jobs_dir / name
            try:
                record = json.loads(path.read_text(encoding='utf-8'))
                job = _DurableJob.from_record(record, path)
            except (OSError, ValueError, KeyError, TypeError):
                continue
            self.durable_jobs[job.job] = job
        try:
            bench_names = sorted(os.listdir(benches_dir))
        except OSError:
            bench_names = []
        for name in bench_names:
            if not name.endswith('.json'):
                continue
            path = benches_dir / name
            try:
                record = json.loads(path.read_text(encoding='utf-8'))
                bench = _DurableBench.from_record(record, path)
            except (OSError, ValueError, KeyError, TypeError):
                continue
            self.durable_benches[bench.bench] = bench

    def _save_durable_job(self, job):
        job.path.parent.mkdir(parents=True, exist_ok=True)
        _atomic_text(job.path, json.dumps(job.to_record(), separators=(',', ':')))

    def _save_durable_bench(self, bench):
        bench.path.parent.mkdir(parents=True, exist_ok=True)
        _atomic_text(bench.path, json.dumps(bench.to_record(), separators=(',', ':')))

    def _bench_state(self, bench):
        state = self.durable_benches.get(bench)
        if state is None:
            state = _DurableBench(bench, self._durable_bench_path(bench))
            self.durable_benches[bench] = state
        return state

    def _bench_holder(self, bench):
        """The non-terminal durable localization currently owning a bench."""
        for job in self.durable_jobs.values():
            if job.bench == bench and not job.terminal:
                return job
        return None

    def _bench_busy_reason(self, bench):
        """``busy`` / ``quarantined`` while the bench refuses new work, else None."""
        state = self.durable_benches.get(bench)
        if state is not None and state.quarantine is not None:
            return 'quarantined'
        if state is not None and state.calibration is not None:
            return 'busy'
        if self._bench_holder(bench) is not None:
            return 'busy'
        return None

    def _recover_durable(self):
        """Take over durable work left behind by a hard-killed broker.

        Every child of the dead broker whose verdict was never recorded is
        unknowable (the exit code died with its parent), so such an attempt is
        never trusted: its process group is reaped first, and only then may the
        trusted lookup recover the real result.  A calibration with no
        confirmed success is discarded and the bench stays quarantined.
        """
        now = time.monotonic()
        table = _proc_table(self.proc_root)
        # A calibration never gets to persist a confirmed success mid-flight;
        # drop the record and keep the quarantine for an explicit retry.  Any
        # calibration group still alive is adopted purely so it gets reaped:
        # its exit can never confirm a success for the discarded record.
        for state in self.durable_benches.values():
            if state.calibration is not None:
                leader = state.calibration.get('leader')
                if isinstance(leader, int) and leader > 0:
                    members = _group_members(leader, table)
                    if members:
                        process = _AdoptedProcess(leader)
                        probe = _Probe(None, state.bench, -1, process, now,
                                       now + max(1.0, float(
                                           state.calibration.get('timeout', 3))),
                                       durable='dcal', djob=None, dbench=state.bench,
                                       adopted=True)
                        probe.phase = 'stopping'
                        probe.reason = 'restart'
                        probe.term_deadline = now
                        self.probes.append(probe)
                        self._signal(leader, signal.SIGTERM)
                state.calibration = None
                self._save_durable_bench(state)
        self._reconcile_unsettled()
        for job in self.durable_jobs.values():
            for revision, attempt in job.attempts.items():
                phase = attempt.get('phase')
                leader = attempt.get('leader')
                if phase in ('exec', 'cleanup'):
                    members = (_group_members(leader, table)
                               if isinstance(leader, int) and leader > 0 else set())
                    if members:
                        # Adopt the orphaned group so the serve loop reaps it
                        # through the ordinary stop machinery before lookup.
                        self._adopt_durable(job, revision, attempt, leader, now, members)
                    else:
                        # No surviving group: the verdict is unknowable, so the
                        # bench ledger gets the single allowed lookup.
                        self._recover_attempt(job, revision, attempt, now)
                elif phase == 'look':
                    # An interrupted lookup is simply retried after any group
                    # cleanup; it never classifies an attempt by itself.
                    leader = attempt.get('look_leader')
                    members = (_group_members(leader, table)
                               if isinstance(leader, int) and leader > 0 else set())
                    if members:
                        self._adopt_durable(job, revision, attempt, leader, now,
                                            members, kind='dlook')
                    else:
                        self._recover_attempt(job, revision, attempt, now)
        # Re-queue whatever still has work; the FIFO ordering of a fresh broker
        # starts with recovered durable work ahead of later submissions.
        self._enqueue_recovered_durable(now)

    def _adopt_durable(self, job, revision, attempt, leader, now, members, kind='dexec'):
        process = _AdoptedProcess(leader)
        probe = _Probe(None, revision, job.revisions.index(revision), process, now,
                       now + job.timeout, durable=kind, djob=job.job, dbench=job.bench,
                       attempt=attempt['attempt'], adopted=True)
        probe.phase = 'stopping'
        probe.reason = 'restart'
        probe.term_deadline = now
        self.probes.append(probe)
        self._signal(leader, signal.SIGTERM)
        attempt['phase'] = 'cleanup'
        attempt['adopted'] = True
        self._save_durable_job(job)

    def _recover_attempt(self, job, revision, attempt, now):
        """Route one unclassified attempt toward its single allowed lookup."""
        if attempt.get('result') in ('pass', 'fail'):
            return
        attempt['phase'] = 'look'
        attempt.pop('leader', None)
        attempt.pop('look_leader', None)
        self._save_durable_job(job)

    def _reconcile_unsettled(self):
        """Make every job carrying an unsettled attempt terminal and quarantined.

        A hard kill could fall between the two persisted records; this rebuilds
        the invariant that an unsettled attempt ends its job and locks its
        bench, no matter which write was the last one on disk.
        """
        for job in self.durable_jobs.values():
            unsettled = any(attempt.get('phase') == 'unsettled'
                            for attempt in job.attempts.values())
            if not unsettled:
                continue
            state = self._bench_state(job.bench)
            if state.quarantine is None:
                state.quarantine = job.job
                self._save_durable_bench(state)
            if not job.terminal:
                if not any(item.result == _UNSETTLED for item in job.observations):
                    for revision, attempt in job.attempts.items():
                        if attempt.get('phase') == 'unsettled':
                            job.observations.append(Evidence(revision, _UNSETTLED))
                self._finish_durable(job, 'inconclusive',
                                     'durable probe could not confirm a real result')

    def _enqueue_recovered_durable(self, now):
        for job in self.durable_jobs.values():
            if job.terminal:
                continue
            pending_lookup = any(attempt.get('phase') == 'look'
                                 for attempt in job.attempts.values())
            if pending_lookup:
                for revision, attempt in job.attempts.items():
                    if attempt.get('phase') == 'look':
                        self.queue.append(('dlook', job.job, revision))
                continue
            revision = job.next_revision()
            if revision is not None:
                self.queue.append(('durable', job.job, revision))

    def _load_generations(self):
        try:
            data = json.loads((self.root / '.generations.json').read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return []
        if not isinstance(data, list):
            return []
        return [item for item in data if isinstance(item, dict) and isinstance(item.get('ident'), str)]

    def _load_active(self):
        try:
            text = (self.root / '.active').read_text(encoding='utf-8').strip()
        except OSError:
            return None
        return text or None

    def _load_limit(self):
        try:
            return int((self.root / '.release-limit').read_text(encoding='ascii').strip())
        except (OSError, ValueError):
            return None

    def persist(self, limit=None):
        _atomic_text(self.root / '.active', (self.active or '') + '\n')
        _atomic_text(self.root / '.generations.json',
                     json.dumps([self.generations[ident] for ident in sorted(self.generations)],
                                separators=(',', ':')))
        if limit is not None:
            _atomic_text(self.root / '.release-limit', f'{limit}\n')

    def in_use(self, ident):
        if ident is None:
            return False
        for request in self.requests.values():
            if request.release == ident and not request.terminal:
                return True
        for check in self.checks.values():
            if not check.terminal and ident in (check.base, check.candidate):
                return True
        return False

    def staged_generation(self):
        """The single successfully staged candidate, if any."""
        for ident, generation in self.generations.items():
            if generation.get('staged'):
                return ident
        return None

    def quota_usage(self):
        """Stored payload bytes plus the still-unstored part of a reservation."""
        total = _payload_bytes(self.root)
        if self.publishing is not None:
            total += max(0, int(self.publishing.get('inflight', 0)))
        return total

    def prune(self):
        """Drop generations no unfinished request still needs."""
        retired = []
        for ident, generation in list(self.generations.items()):
            # The active generation and the staged candidate are always kept.
            if ident == self.active or generation.get('staged') or self.in_use(ident):
                continue
            del self.generations[ident]
            source = generation.get('source')
            if isinstance(source, str):
                shutil.rmtree(self.root / source, ignore_errors=True)
            retired.append(ident)
        if retired:
            self.persist()

    def source_dir(self):
        """Return the directory that holds the active generation's payload."""
        generation = self.generations.get(self.active)
        if generation is None:
            return None
        source = generation.get('source')
        if isinstance(source, str):
            return str(self.root / source)
        return None

    def generation_source(self, ident):
        generation = self.generations.get(ident)
        if generation is None:
            return None
        source = generation.get('source')
        if isinstance(source, str):
            return str(self.root / source)
        return None

    # -- publishing --------------------------------------------------------

    def _publish_start(self, message):
        try:
            manifest_size = _release_size(message.get('manifest_size'), 'manifest')
            program_size = _release_size(message.get('program_size'), 'program')
            byte_limit = _release_limit(message.get('byte_limit'))
            token = message.get('token')
            owner_pid = message.get('owner_pid')
            stage = bool(message.get('stage'))
            if not isinstance(token, str) or not token:
                raise ValueError('invalid publish token')
            if not isinstance(owner_pid, int) or isinstance(owner_pid, bool) or owner_pid <= 0:
                raise ValueError('invalid owner pid')
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        now = time.monotonic()
        self.cleanup_publish()
        self.cleanup_owners(now)
        if self.publishing is not None:
            return {'ok': False, 'kind': 'runtime',
                    'message': 'another release publish is in progress'}
        if stage and self.active is None:
            return {'ok': False, 'kind': 'runtime',
                    'message': 'cannot stage a candidate before the first release is active'}
        if stage and self.staged_generation() is not None:
            return {'ok': False, 'kind': 'runtime',
                    'message': 'a staged release candidate already exists'}
        # ``_release_limit`` already checks the 2 bytes..32 MiB range; here
        # only the once-fixed value of this particular pool matters.
        if self.limit is not None and byte_limit != self.limit:
            return {'ok': False, 'kind': 'value',
                    'message': f'pool release limit is fixed at {self.limit} bytes'}
        self.prune()
        needed = manifest_size + program_size
        if self.quota_usage() + needed > byte_limit:
            return {'ok': False, 'kind': 'storage',
                    'message': 'pool release storage is full'}
        source = 'gen-' + uuid.uuid4().hex
        try:
            os.mkdir(self.root / source, 0o700)
        except OSError:
            return {'ok': False, 'kind': 'runtime',
                    'message': 'could not allocate release storage'}
        self.publishing = {'token': token, 'owner_pid': owner_pid,
                           'started': now, 'manifest_size': manifest_size,
                           'program_size': program_size, 'byte_limit': byte_limit,
                           'inflight': manifest_size + program_size, 'stage': stage}
        self.source = source
        # The limit is fixed by the first successful publish, so keep track of
        # a still-uninstalled attempt without writing it until it succeeds.
        self.persist(limit=byte_limit if self.limit is None else None)
        return {'ok': True, 'source': source}

    def _publish_finish(self, message):
        try:
            self.cleanup_publish()
            publishing = self._owned_publish(message.get('token'))
            source = self.source
            names = [message.get('manifest_name'), message.get('program_name')]
            ident = message.get('ident')
            if not isinstance(ident, str) or not ident:
                raise ValueError('invalid release identifier')
            if not all(isinstance(name, str) and name for name in names):
                raise ValueError('invalid release payload names')
            if any(name.startswith(('/', '.')) or '/' in name for name in names):
                raise ValueError('invalid release payload names')
            if source is None:
                raise ValueError('release storage was reclaimed before install')
            manifest = self.root / names[0]
            program = self.root / names[1]
            for path, expected in ((manifest, publishing['manifest_size']),
                                   (program, publishing['program_size'])):
                info = os.stat(path, follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode) or info.st_size != expected:
                    raise ValueError('release payload is incomplete')
            manifest_bytes = manifest.read_bytes()
            program_bytes = program.read_bytes()
            canonical, parsed = _decode_manifest(manifest_bytes, publishing['manifest_size'])
            _decode_program(program_bytes, publishing['program_size'])
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        except (OSError, KeyError) as error:
            return {'ok': False, 'kind': 'value',
                    'message': f'release payload could not be installed: {error}'}
        target = self.root / source
        try:
            os.replace(manifest, target / 'revisions.json')
            os.replace(program, target / 'probe.py')
        except OSError as error:
            return {'ok': False, 'kind': 'value',
                    'message': f'release payload could not be installed: {error}'}
        stage = bool(publishing.get('stage'))
        if stage and self.staged_generation() is not None:
            shutil.rmtree(target, ignore_errors=True)
            self.publishing = None
            self.source = None
            return {'ok': False, 'kind': 'runtime',
                    'message': 'a staged release candidate already exists'}
        generation = {'ident': ident, 'source': source,
                      'versions': sorted(parsed), 'staged': stage}
        self.generations[ident] = generation
        if not stage:
            self.active = ident
        self.publishing = None
        self.source = None
        self.limit = publishing['byte_limit']
        self.persist(limit=self.limit)
        return {'ok': True, 'release': ident}

    def _owned_publish(self, token):
        publishing = self.publishing
        if publishing is None or publishing.get('token') != token:
            raise ValueError('unknown release publish')
        return publishing

    def _publish_abort(self, message):
        token = message.get('token')
        publishing = self.publishing
        if publishing is None or publishing.get('token') != token:
            return {'ok': True, 'owned': False}
        source = self.source
        self.publishing = None
        self.source = None
        if isinstance(source, str):
            shutil.rmtree(self.root / source, ignore_errors=True)
        self.persist()
        return {'ok': True, 'owned': True}

    def _publish_progress(self, message):
        publishing = self.publishing
        if publishing is None or publishing.get('token') != message.get('token'):
            return {'ok': False, 'kind': 'value', 'message': 'unknown release publish'}
        inflight = message.get('inflight')
        if isinstance(inflight, bool) or not isinstance(inflight, int) or inflight < 0:
            return {'ok': False, 'kind': 'value', 'message': 'invalid release progress'}
        publishing['inflight'] = inflight
        return {'ok': True}

    def _active_release(self):
        return {'ok': True, 'release': self.active}

    def cleanup_publish(self):
        publishing = self.publishing
        if publishing is None:
            return
        info = _proc_info(publishing['owner_pid'], self.proc_root)
        # A live publisher may legitimately pause inside a blocking ``read``;
        # its reservation stays valid until that process disappears.
        if _running_state(info):
            return
        source = self.source
        self.publishing = None
        self.source = None
        if isinstance(source, str):
            shutil.rmtree(self.root / source, ignore_errors=True)
        self.persist()

    # -- release command ---------------------------------------------------

    def handle(self, message):
        operation = message.get('op')
        if operation == 'submit':
            return self._submit(message)
        if operation == 'submit_release':
            return self._submit_release(message)
        if operation == 'submit_rollback':
            return self._submit_rollback(message)
        if operation == 'submit_latency':
            return self._submit_latency(message)
        if operation == 'cancel':
            return self._cancel(message)
        if operation == 'submit_durable':
            return self._submit_durable(message)
        if operation == 'open_durable':
            return self._open_durable(message)
        if operation == 'recover_bench':
            return self._recover_bench(message)
        if operation == 'recover_status':
            return self._recover_status(message)
        if operation == 'publish_start':
            return self._publish_start(message)
        if operation == 'publish_finish':
            return self._publish_finish(message)
        if operation == 'publish_abort':
            return self._publish_abort(message)
        if operation == 'publish_progress':
            return self._publish_progress(message)
        if operation == 'active_release':
            return self._active_release()
        if operation == 'discard_staged':
            return self._discard_staged(message)
        if operation == 'submit_release_check':
            return self._submit_release_check(message)
        if operation == 'check_cancel':
            return self._check_cancel(message)
        if operation == 'promote':
            return self._promote(message)
        if operation in ('check_result',):
            raise AssertionError('check_result is handled by the server loop')
        if operation in ('result', 'durable_result', 'recover_status'):
            raise AssertionError('result is handled by the server loop')
        return {'ok': False, 'kind': 'error', 'message': 'unknown pool operation'}

    # -- staged candidates -------------------------------------------------

    def _discard_staged(self, message):
        candidate = message.get('candidate')
        generation = self.generations.get(candidate) if isinstance(candidate, str) else None
        if generation is None or not generation.get('staged'):
            return {'ok': False, 'kind': 'value',
                    'message': 'unknown staged release candidate'}
        for check in self.checks.values():
            if not check.terminal and check.candidate == candidate:
                return {'ok': False, 'kind': 'runtime',
                        'message': 'staged candidate is still used by a release check'}
        del self.generations[candidate]
        source = generation.get('source')
        if isinstance(source, str):
            shutil.rmtree(self.root / source, ignore_errors=True)
        self.persist()
        return {'ok': True}

    # -- release checks ----------------------------------------------------

    def _submit_release_check(self, message):
        try:
            candidate = message.get('candidate')
            revision = message.get('revision')
            record = _record_command(message.get('record'))
            trace_limit = _trace_limit_value(message.get('trace_limit'))
            timeout = _check_timeout_value(message.get('timeout'))
            owner_pid = message.get('owner_pid')
            token = message.get('token')
            if not isinstance(candidate, str) or not candidate:
                raise ValueError('invalid candidate identifier')
            if not isinstance(revision, str) or not revision:
                raise ValueError('invalid revision')
            if not isinstance(owner_pid, int) or isinstance(owner_pid, bool) or owner_pid <= 0:
                raise ValueError('invalid owner pid')
            if not isinstance(token, str) or not token:
                raise ValueError('invalid request token')
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        if self.slots < 2:
            return {'ok': False, 'kind': 'value',
                    'message': 'release checks require a pool with at least two slots'}
        staged = self.generations.get(candidate)
        if staged is None or not staged.get('staged'):
            return {'ok': False, 'kind': 'value',
                    'message': 'unknown staged release candidate'}
        if self.active is None or self.active not in self.generations:
            return {'ok': False, 'kind': 'runtime', 'message': 'pool has no active release'}
        base = self.generations[self.active]
        base_versions = set(base.get('versions', ()))
        candidate_versions = set(staged.get('versions', ()))
        if revision not in base_versions or revision not in candidate_versions:
            return {'ok': False, 'kind': 'value',
                    'message': f'revision {revision!r} must exist in both release generations'}
        now = time.monotonic()
        self.cleanup_owners(now)
        if any(not check.terminal for check in self.checks.values()):
            return {'ok': False, 'kind': 'runtime',
                    'message': 'a release check is already in progress'}
        unfinished = sum(1 for req in self.requests.values() if not req.terminal)
        unfinished += sum(1 for check in self.checks.values() if not check.terminal)
        if unfinished >= _MAX_REQUESTS:
            return {'ok': False, 'kind': 'runtime',
                    'message': f'pool already has {_MAX_REQUESTS} unfinished requests'}
        check_id = uuid.uuid4().hex
        spool_dir = self.root / ('check-' + check_id)
        try:
            os.mkdir(spool_dir, 0o700)
        except OSError:
            return {'ok': False, 'kind': 'runtime',
                    'message': 'could not allocate release-check storage'}
        check = _ReleaseCheck(
            check_id, token, owner_pid, self.active, candidate,
            self.generation_source(self.active), self.generation_source(candidate),
            revision, timeout, trace_limit, spool_dir)
        try:
            process = subprocess.Popen(
                list(record), cwd=str(self.root),
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                start_new_session=True, close_fds=True)
        except OSError:
            shutil.rmtree(spool_dir, ignore_errors=True)
            return {'ok': False, 'kind': 'value',
                    'message': 'could not launch the recording command'}
        os.set_blocking(process.stdout.fileno(), False)
        recorder = _Recorder(check, process, now, now + timeout)
        check.recorder = recorder
        self.checks[check_id] = check
        self.recorders.append(recorder)
        if self.server is not None:
            self.server.add_reader(process.stdout, lambda fd, c=check: self._read_recorder(c, fd))
        return {'ok': True, 'check': check_id}

    def _lookup_check(self, message):
        check = self.checks.get(message.get('check'))
        if check is None or message.get('token') != check.token:
            raise KeyError('unknown release check')
        return check

    def _check_cancel(self, message):
        try:
            check = self._lookup_check(message)
        except KeyError as error:
            return {'ok': False, 'kind': 'error', 'message': error.args[0]}
        if check.terminal or check.cancelled:
            return {'ok': True, 'accepted': False}
        check.cancelled = True
        self._abort_check(check)
        return {'ok': True, 'accepted': True}

    def _promote(self, message):
        try:
            check = self._lookup_check(message)
        except KeyError as error:
            return {'ok': False, 'kind': 'error', 'message': error.args[0]}
        # Order matters: an unfinished/non-approved check is ``unverified``
        # before any staleness is considered.
        if not check.terminal or check.status != 'approved':
            return {'ok': False, 'kind': 'gate', 'reason': 'unverified'}
        if self.active != check.base:
            return {'ok': False, 'kind': 'gate', 'reason': 'stale_base'}
        generation = self.generations.get(check.candidate)
        if generation is None or not generation.get('staged'):
            return {'ok': False, 'kind': 'gate', 'reason': 'stale_candidate'}
        previous = self.active
        generation['staged'] = False
        self.active = check.candidate
        check.promoted = True
        self.persist()
        # The displaced generation stays until its in-flight localizations end.
        self.prune()
        return {'ok': True, 'release': check.candidate, 'previous': previous}


    def _accept(self, message, release, source):
        try:
            revisions = _pool_revisions(message.get('revisions'))
            timeout = message.get('timeout')
            if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
                raise ValueError('probe timeout must be a positive number')
            owner_pid = message.get('owner_pid')
            token = message.get('token')
            if not isinstance(owner_pid, int) or isinstance(owner_pid, bool) or owner_pid <= 0:
                raise ValueError('invalid owner pid')
            if not isinstance(token, str) or not token:
                raise ValueError('invalid request token')
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        if release is not None and source is None:
            return {'ok': False, 'kind': 'runtime',
                    'message': 'release payload is no longer available'}
        now = time.monotonic()
        self.cleanup_owners(now)
        live = sum(1 for req in self.requests.values() if not req.terminal)
        if live >= _MAX_REQUESTS:
            return {'ok': False, 'kind': 'runtime',
                    'message': f'pool already has {_MAX_REQUESTS} unfinished localizations'}
        request_id = uuid.uuid4().hex
        request = _Request(request_id, token, revisions, (), float(timeout), owner_pid,
                           str(self.root), release, source)
        self.requests[request_id] = request
        self.order += 1
        self.queue.append(request_id)
        self.assign_waiters(now)
        return {'ok': True, 'request': request_id,
                'release': request.release}

    def _submit(self, message):
        try:
            command = _pool_command(message.get('command'))
            cwd = message.get('cwd')
            if not isinstance(cwd, str) or not os.path.isdir(cwd):
                cwd = str(self.root)
            owner_pid = message.get('owner_pid')
            token = message.get('token')
            revisions = _pool_revisions(message.get('revisions'))
            timeout = message.get('timeout')
            if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
                raise ValueError('probe timeout must be a positive number')
            if not isinstance(owner_pid, int) or isinstance(owner_pid, bool) or owner_pid <= 0:
                raise ValueError('invalid owner pid')
            if not isinstance(token, str) or not token:
                raise ValueError('invalid request token')
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        now = time.monotonic()
        self.cleanup_owners(now)
        live = sum(1 for req in self.requests.values() if not req.terminal)
        if live >= _MAX_REQUESTS:
            return {'ok': False, 'kind': 'runtime',
                    'message': f'pool already has {_MAX_REQUESTS} unfinished localizations'}
        request_id = uuid.uuid4().hex
        request = _Request(request_id, token, revisions, command, float(timeout), owner_pid, cwd)
        self.requests[request_id] = request
        self.order += 1
        self.queue.append(request_id)
        self.assign_waiters(now)
        return {'ok': True, 'request': request_id, 'release': request.release}

    def _submit_release(self, message):
        release = self.active
        if release is None:
            return {'ok': False, 'kind': 'runtime',
                    'message': 'pool has no active release'}
        source = self.source_dir()
        try:
            revisions = _pool_revisions(message.get('revisions'))
            versions = set(self.generations[release].get('versions', ()))
            for revision in revisions:
                if revision not in versions:
                    raise ValueError(f'revision {revision!r} is not in the active release')
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        return self._accept(message, release, source)

    def _submit_rollback(self, message):
        try:
            problem = _RollbackProblem(
                message.get('deps'), message.get('costs'),
                message.get('required', ()), message.get('excluded', ()))
            seed = _normalize_seed(message.get('seed'), problem)
            budget = _normalize_budget(message.get('budget'))
            command = _pool_command(message.get('command'))
            cwd = message.get('cwd')
            if not isinstance(cwd, str) or not os.path.isdir(cwd):
                cwd = str(self.root)
            timeout = message.get('timeout')
            if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
                raise ValueError('probe timeout must be a positive number')
            owner_pid = message.get('owner_pid')
            token = message.get('token')
            if not isinstance(owner_pid, int) or isinstance(owner_pid, bool) or owner_pid <= 0:
                raise ValueError('invalid owner pid')
            if not isinstance(token, str) or not token:
                raise ValueError('invalid request token')
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        now = time.monotonic()
        self.cleanup_owners(now)
        live = sum(1 for req in self.requests.values() if not req.terminal)
        if live >= _MAX_REQUESTS:
            return {'ok': False, 'kind': 'runtime',
                    'message': f'pool already has {_MAX_REQUESTS} unfinished localizations'}
        request_id = uuid.uuid4().hex
        search = _RollbackSearch(problem, seed, budget)
        request = _Request(request_id, token, (), command, float(timeout), owner_pid, cwd,
                           rollback=search)
        self.requests[request_id] = request
        self.order += 1
        self.queue.append(request_id)
        self.assign_waiters(now)
        return {'ok': True, 'request': request_id, 'release': request.release}

    def _submit_latency(self, message):
        try:
            revisions = _pool_revisions(message.get('revisions'))
            command = _pool_command(message.get('command'))
            samples, delta_us, max_slow = _latency_parameters(
                message.get('samples'), message.get('delta_us'),
                message.get('max_slow'))
            budget = message.get('budget')
            if isinstance(budget, bool) or not isinstance(budget, int) \
                    or not 2 <= budget <= len(revisions):
                raise ValueError(
                    'budget must be an integer between 2 and the revision count')
            timeout = message.get('timeout')
            if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
                raise ValueError('probe timeout must be a positive number')
            cwd = message.get('cwd')
            if not isinstance(cwd, str) or not os.path.isdir(cwd):
                cwd = str(self.root)
            owner_pid = message.get('owner_pid')
            token = message.get('token')
            if not isinstance(owner_pid, int) or isinstance(owner_pid, bool) or owner_pid <= 0:
                raise ValueError('invalid owner pid')
            if not isinstance(token, str) or not token:
                raise ValueError('invalid request token')
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        now = time.monotonic()
        self.cleanup_owners(now)
        live = sum(1 for req in self.requests.values() if not req.terminal)
        if live >= _MAX_REQUESTS:
            return {'ok': False, 'kind': 'runtime',
                    'message': f'pool already has {_MAX_REQUESTS} unfinished localizations'}
        request_id = uuid.uuid4().hex
        work_dir = self.root / ('latency-' + request_id)
        try:
            os.mkdir(work_dir, 0o700)
        except OSError:
            return {'ok': False, 'kind': 'runtime',
                    'message': 'could not allocate latency scratch storage'}
        search = _LatencySearch(revisions, samples, delta_us, max_slow, budget)
        request = _Request(request_id, token, revisions, command, float(timeout),
                           owner_pid, cwd, latency=search, latency_dir=work_dir)
        self.requests[request_id] = request
        self.order += 1
        self.queue.append(request_id)
        self.assign_waiters(now)
        return {'ok': True, 'request': request_id}

    def _lookup(self, message):
        request = self.requests.get(message.get('request'))
        if request is None:
            raise KeyError('unknown localization request')
        if message.get('token') != request.token:
            raise KeyError('unknown localization request')
        return request

    def _cancel(self, message):
        try:
            request = self._lookup(message)
        except KeyError as error:
            return {'ok': False, 'kind': 'error', 'message': str(error.args[0])}
        if request.terminal or request.cancelled:
            return {'ok': True, 'accepted': False}
        request.cancelled = True
        request.pending = False
        if request.probe is None:
            self.finish_cancelled(request)
        else:
            request.probe.abandoned = True
        return {'ok': True, 'accepted': True}

    # -- durable localization requests -------------------------------------

    def _submit_durable(self, message):
        try:
            job = _durable_name(message.get('job'), 'job')
            bench = _durable_name(message.get('bench'), 'bench')
            revisions = _pool_revisions(message.get('revisions'))
            command = _pool_command(message.get('command'))
            lookup = _pool_command(message.get('lookup'))
            timeout = _durable_timeout(message.get('timeout'))
            cwd = message.get('cwd')
            if not isinstance(cwd, str) or not os.path.isdir(cwd):
                cwd = str(self.root)
            token = message.get('token')
            if not isinstance(token, str) or not token:
                raise ValueError('invalid request token')
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        existing = self.durable_jobs.get(job)
        if existing is not None:
            expected = {
                'bench': bench, 'revisions': list(revisions),
                'command': list(command), 'lookup': list(lookup),
                'timeout': timeout,
            }
            if existing.fingerprint() != expected:
                return {'ok': False, 'kind': 'value',
                        'message': f'durable job {job!r} already exists with different parameters'}
            existing.tokens.add(token)
            self._save_durable_job(existing)
            return {'ok': True, 'job': job, 'token': token}
        reason = self._bench_busy_reason(bench)
        if reason is not None:
            return {'ok': False, 'kind': 'bench', 'reason': reason}
        if len(self.durable_jobs) >= _MAX_DURABLE_JOBS:
            return {'ok': False, 'kind': 'runtime',
                    'message': f'pool already holds {_MAX_DURABLE_JOBS} durable jobs'}
        path = self._durable_job_path(job)
        djob = _DurableJob(job, bench, revisions, command, lookup, timeout, cwd, path)
        djob.tokens.add(token)
        # Persist acceptance before anything can run: a caller that exits at
        # this point never withdraws the order, and a restart finds the job.
        self.durable_jobs[job] = djob
        self._save_durable_job(djob)
        # Make sure the bench record exists so its exclusivity is visible even
        # before the first probe launches.
        self._save_durable_bench(self._bench_state(bench))
        now = time.monotonic()
        self.queue.append(('durable', job, djob.next_revision()))
        self.assign_waiters(now)
        return {'ok': True, 'job': job, 'token': token}

    def _open_durable(self, message):
        job = message.get('job')
        djob = self.durable_jobs.get(job) if isinstance(job, str) else None
        if djob is None:
            return {'ok': False, 'kind': 'value',
                    'message': f'unknown durable localization job {job!r}'}
        token = message.get('token')
        if not isinstance(token, str) or not token:
            return {'ok': False, 'kind': 'value', 'message': 'invalid request token'}
        djob.tokens.add(token)
        self._save_durable_job(djob)
        return {'ok': True, 'job': job, 'token': token}

    def _lookup_durable(self, message):
        djob = self.durable_jobs.get(message.get('job'))
        if djob is None or message.get('token') not in djob.tokens:
            raise KeyError('unknown durable localization job')
        return djob

    def durable_result_reply(self, message):
        try:
            djob = self._lookup_durable(message)
        except KeyError as error:
            return {'ok': False, 'kind': 'value', 'message': error.args[0]}
        if not djob.terminal:
            return None
        observations = [[item.revision, item.result] for item in djob.observations]
        reply = {'ok': True, 'kind': djob.kind, 'observations': observations}
        if djob.kind == 'boundary':
            reply['last_good'] = djob.revisions[djob.good]
            reply['first_bad'] = djob.revisions[djob.bad]
        else:
            reply['message'] = djob.message
        return reply

    def _recover_bench(self, message):
        try:
            bench = _durable_name(message.get('bench'), 'bench')
            job = _durable_name(message.get('job'), 'job')
            calibration = _pool_command(message.get('calibration'))
            timeout = _durable_timeout(message.get('timeout'))
            token = message.get('token')
            if not isinstance(token, str) or not token:
                raise ValueError('invalid request token')
        except ValueError as error:
            return {'ok': False, 'kind': 'value', 'message': str(error)}
        state = self.durable_benches.get(bench)
        if state is None or state.quarantine is None:
            return {'ok': False, 'kind': 'value',
                    'message': f'bench {bench!r} is not quarantined'}
        if state.quarantine != job:
            return {'ok': False, 'kind': 'value',
                    'message': (f'bench {bench!r} is quarantined by job '
                                f'{state.quarantine!r}, not {job!r}')}
        if state.calibration is not None:
            return {'ok': False, 'kind': 'bench', 'reason': 'busy'}
        # A new calibration supersedes any transient verdict of an earlier one.
        state.last_verdict = None
        state.calibration = {
            'token': token, 'command': list(calibration), 'timeout': timeout,
            'cwd': str(self.root),
        }
        self._save_durable_bench(state)
        now = time.monotonic()
        # The calibration shares the ordinary FIFO and slots; the bench group
        # must be fully reaped before it is admitted (assign_waiters enforces
        # this and keeps the entry queued while cleanup continues).
        self.queue.append(('dcal', bench, None))
        self.assign_waiters(now)
        return {'ok': True}

    def _recover_status(self, message):
        bench = message.get('bench')
        token = message.get('token')
        state = self.durable_benches.get(bench) if isinstance(bench, str) else None
        if state is not None and state.last_verdict is not None \
                and state.last_verdict[0] == token:
            # This caller's calibration has finished; collect its verdict even
            # when a failure already released the slot for a retry.
            return {'ok': True, 'finished': True,
                    'success': state.last_verdict[1] == 'success'}
        if state is None or state.quarantine is None:
            return {'ok': False, 'kind': 'value',
                    'message': f'bench {bench!r} is not quarantined'}
        calibration = state.calibration
        if calibration is None or calibration.get('token') != token:
            return {'ok': False, 'kind': 'bench', 'reason': 'busy'}
        if calibration.get('verdict') is None:
            return None
        return {'ok': True, 'finished': True,
                'success': calibration.get('verdict') == 'success'}

    def result_reply(self, message):
        try:
            request = self._lookup(message)
        except KeyError as error:
            return {'ok': False, 'kind': 'error', 'message': error.args[0]}
        if not request.terminal:
            return None
        return self._compose(request)

    def _compose(self, request):
        if request.latency is not None:
            observations = [{
                'revision': item.revision, 'result': item.result,
                'pairs': item.pairs, 'slow': item.slow,
                'peak_buffer_bytes': item.peak_buffer_bytes,
                'peak_scratch_bytes': item.peak_scratch_bytes,
            } for item in request.observations]
            reply = {'ok': True, 'kind': request.kind, 'observations': observations}
            search = request.latency
            if request.kind == 'latency_boundary':
                reply['last_good'] = request.revisions[search.good]
                reply['first_bad'] = request.revisions[search.bad]
            elif request.kind == 'latency_inconclusive':
                # An inconclusive run still reports the narrowest proven
                # interval once a pass-then-fail bracket exists; without that
                # bracket both bounds are None.
                if search.good is not None and search.bad is not None:
                    reply['last_good'] = request.revisions[search.good]
                    reply['first_bad'] = request.revisions[search.bad]
                else:
                    reply['last_good'] = None
                    reply['first_bad'] = None
                reply['message'] = request.message
            elif request.kind == 'cancelled':
                reply['last_good'] = None
                reply['first_bad'] = None
                reply['message'] = request.message
            return reply
        observations = [[item.revision, item.result] for item in request.observations]
        reply = {'ok': True, 'kind': request.kind, 'observations': observations}
        if request.kind == 'boundary':
            reply['last_good'] = request.revisions[request.good]
            reply['first_bad'] = request.revisions[request.bad]
        elif request.kind == 'rollback':
            reply['kept'] = list(request.kept or ())
        elif request.kind in ('inconclusive', 'cancelled', 'contradiction'):
            reply['message'] = request.message
        return reply    # -- scheduling ---------------------------------------------------------

    def occupied(self):
        # Only replay probes hold test-resource slots; recorders never do.
        return len(self.probes)

    def _bench_in_cleanup(self, bench):
        """True while a process group of the bench is still being reaped."""
        return any(probe.dbench == bench for probe in self.probes)

    def assign_waiters(self, now):
        # Durable entries that cannot take their bench yet (a group is still
        # being cleaned) go back to the front in their original order, so the
        # shared FIFO is preserved without blocking other benches' free slots.
        deferred = []
        while self.occupied() < self.slots and self.queue:
            entry = self.queue.popleft()
            if isinstance(entry, tuple) and entry:
                tag = entry[0]
                if tag == 'check':
                    self._assign_check(entry, now)
                    continue
                if tag in ('durable', 'dlook', 'dcal'):
                    if not self._assign_durable(entry, now):
                        deferred.append(entry)
                    continue
            request = self.requests.get(entry)
            if request is None or request.terminal or request.cancelled:
                if request is not None:
                    request.pending = False
                continue
            if request.probe is not None or not request.pending:
                continue
            revision = self.next_revision(request)
            if revision is None:
                request.pending = False
                if request.rollback is not None:
                    self.finish(request, 'inconclusive',
                                'rollback search has no next configuration')
                elif request.latency is not None and not request.terminal:
                    terminal = request.latency.terminal_kind or 'latency_inconclusive'
                    self.finish(request, terminal, request.latency.message)
                elif request.awaiting == 'search' and request.bad - request.good <= 1:
                    self.finish(request, 'boundary')
                continue
            request.pending = False
            self.launch(request, revision, now)
        if deferred:
            self.queue.extendleft(reversed(deferred))

    def _assign_durable(self, entry, now):
        """Launch one durable queue entry; False means its bench is not clean."""
        tag, key, revision = entry
        if tag == 'dcal':
            return self._assign_calibration(key, now)
        djob = self.durable_jobs.get(key)
        if djob is None or djob.terminal:
            return True
        if self._bench_in_cleanup(djob.bench):
            return False
        if tag == 'dlook':
            attempt = djob.attempts.get(revision)
            if attempt is None or attempt.get('phase') != 'look':
                return True
            if attempt.get('result') in ('pass', 'fail'):
                return True
            self.launch_durable_lookup(djob, revision, attempt, now)
            return True
        attempt = djob.attempts.get(revision)
        if attempt is not None or djob.next_revision() != revision:
            # The version was already launched (or the plan moved on); never
            # start a second execution command for the same job/version.
            return True
        self.launch_durable_exec(djob, revision, now)
        return True

    def _assign_calibration(self, bench, now):
        state = self.durable_benches.get(bench)
        if state is None or state.quarantine is None or state.calibration is None:
            return True
        calibration = state.calibration
        if calibration.get('verdict') is not None or calibration.get('started'):
            return True
        if self._bench_in_cleanup(bench):
            return False
        self.launch_calibration(state, now)
        return True

    def _durable_env(self, djob, attempt_id):
        env = dict(os.environ)
        env['REGRESSION_BENCH'] = djob.bench
        env['REGRESSION_ATTEMPT_ID'] = attempt_id
        return env

    def launch_durable_exec(self, djob, revision, now):
        """Start the one allowed execution command of a job/version."""
        attempt_id = uuid.uuid4().hex
        # Persist the attempt before spawning so a hard kill can never lose
        # the fact that this version was started, which forbids a re-run.
        attempt = {'attempt': attempt_id, 'revision': revision, 'phase': 'exec',
                   'result': None, 'leader': None}
        djob.attempts[revision] = attempt
        self._save_durable_job(djob)
        args = [*djob.command, revision]
        try:
            process = subprocess.Popen(
                args, cwd=djob.cwd,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL, env=self._durable_env(djob, attempt_id),
                start_new_session=True, close_fds=True)
        except OSError:
            # The command never started, so no trusted 0/1 can exist. Execution
            # is never retried: the bench ledger gets to answer via lookup.
            attempt['phase'] = 'look'
            attempt.pop('leader', None)
            self._save_durable_job(djob)
            self.queue.append(('dlook', djob.job, revision))
            return
        attempt['leader'] = process.pid
        self._save_durable_job(djob)
        probe = _Probe(None, revision, djob.revisions.index(revision), process, now,
                       now + djob.timeout, durable='dexec', djob=djob.job,
                       dbench=djob.bench, attempt=attempt_id)
        self.probes.append(probe)

    def launch_durable_lookup(self, djob, revision, attempt, now):
        """Ask the bench ledger to attest the real result of one attempt."""
        attempt_id = attempt['attempt']
        args = [*djob.lookup, attempt_id]
        try:
            process = subprocess.Popen(
                args, cwd=djob.cwd, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                env=self._durable_env(djob, attempt_id),
                start_new_session=True, close_fds=True)
        except OSError:
            # The trusted lookup itself cannot run: the attempt stays
            # unconfirmable and the version is settled as unsettled rather
            # than distinguished by re-running the operation.
            self._settle_unsettled(djob, revision)
            return
        os.set_blocking(process.stdout.fileno(), False)
        attempt['phase'] = 'look'
        attempt['look_leader'] = process.pid
        self._save_durable_job(djob)
        probe = _Probe(None, revision, djob.revisions.index(revision), process, now,
                       now + djob.timeout, durable='dlook', djob=djob.job,
                       dbench=djob.bench, attempt=attempt_id)
        self.probes.append(probe)
        if self.server is not None:
            self.server.add_reader(
                process.stdout,
                lambda fd, j=djob.job, r=revision: self._read_durable_lookup(j, r, fd))

    def _find_durable_probe(self, job_name, revision, kind):
        for probe in self.probes:
            if (probe.durable == kind and probe.djob == job_name
                    and probe.revision == revision):
                return probe
        return None

    def _read_durable_lookup(self, job_name, revision, fd):
        djob = self.durable_jobs.get(job_name)
        probe = self._find_durable_probe(job_name, revision, 'dlook')
        if djob is None or probe is None or djob.terminal:
            self._drain_fd(fd.fileno())
            return
        try:
            chunk = os.read(fd.fileno(), 65536)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            probe.stdio_done = True
            return
        if not chunk:
            probe.stdio_done = True
            return
        if len(probe.stdout_buf) >= _LOOKUP_MAX_BYTES:
            probe.output_limit = True
            return
        room = _LOOKUP_MAX_BYTES - len(probe.stdout_buf)
        probe.stdout_buf.extend(chunk[:room])
        if len(chunk) > room:
            probe.output_limit = True

    def launch_calibration(self, state, now):
        """Run the trusted calibration command exactly as supplied."""
        calibration = state.calibration
        env = dict(os.environ)
        env['REGRESSION_BENCH'] = state.bench
        try:
            process = subprocess.Popen(
                list(calibration['command']),
                cwd=calibration.get('cwd') or str(self.root),
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL, env=env,
                start_new_session=True, close_fds=True)
        except OSError:
            calibration['verdict'] = 'failure'
            calibration['finished'] = True
            self._save_durable_bench(state)
            return
        calibration['started'] = True
        calibration['leader'] = process.pid
        self._save_durable_bench(state)
        probe = _Probe(None, state.bench, -1, process, now,
                       now + float(calibration['timeout']),
                       durable='dcal', djob=None, dbench=state.bench)
        self.probes.append(probe)

    # -- durable probe finalisation ----------------------------------------

    def finalize_durable_probe(self, probe):
        if probe.durable == 'dcal':
            self._finalize_calibration(probe)
            return
        djob = self.durable_jobs.get(probe.djob)
        if djob is None or djob.terminal:
            return
        attempt = djob.attempts.get(probe.revision)
        if attempt is None or attempt.get('attempt') != probe.attempt:
            return
        if probe.durable == 'dlook':
            self._finalize_lookup(djob, probe, attempt)
        else:
            self._finalize_exec(djob, probe, attempt)

    def _finalize_exec(self, djob, probe, attempt):
        try:
            probe.process.poll()
        except OSError:
            pass
        trusted = (not probe.adopted and probe.reason == 'exit'
                   and probe.status in (0, 1))
        if trusted:
            state = 'pass' if probe.status == 0 else 'fail'
            attempt['phase'] = 'done'
            attempt['result'] = state
            attempt.pop('leader', None)
            self._save_durable_job(djob)
            self._dispatch_durable(djob, probe.revision, state)
            return
        # No trustworthy 0/1 (timeout, odd exit, launch loss, broker restart):
        # the real operation may already have happened.  The group has been
        # reaped by the stop machinery; let the bench ledger answer once.
        attempt['phase'] = 'look'
        attempt.pop('leader', None)
        self._save_durable_job(djob)
        self.queue.append(('dlook', djob.job, probe.revision))
        self.assign_waiters(time.monotonic())

    def _finalize_lookup(self, djob, probe, attempt):
        try:
            probe.process.poll()
        except OSError:
            pass
        if not probe.stdio_done and not probe.adopted:
            self._drain_fd(probe.process.stdout.fileno())
            probe.stdio_done = True
        if self.server is not None and not probe.adopted:
            self.server.remove_reader(probe.process.stdout)
        if not probe.adopted:
            try:
                probe.process.stdout.close()
            except OSError:
                pass
        if probe.adopted:
            # A lookup interrupted by a service restart is safe to retry: it
            # is a read of the bench ledger, never a new bench operation.
            attempt['phase'] = 'look'
            attempt.pop('look_leader', None)
            self._save_durable_job(djob)
            self.queue.append(('dlook', djob.job, probe.revision))
            return
        recovered = None
        if (probe.reason == 'exit' and probe.status == 0 and not probe.output_limit
                and bytes(probe.stdout_buf) in (b'pass\n', b'fail\n')):
            recovered = bytes(probe.stdout_buf)[:4].decode('ascii')
        if recovered is not None:
            attempt['phase'] = 'done'
            attempt['result'] = recovered
            attempt.pop('look_leader', None)
            self._save_durable_job(djob)
            self._dispatch_durable(djob, probe.revision, recovered)
            return
        attempt['phase'] = 'unsettled'
        attempt['result'] = None
        attempt.pop('look_leader', None)
        self._settle_unsettled(djob, probe.revision)

    def _finalize_calibration(self, probe):
        state = self.durable_benches.get(probe.dbench)
        if state is None:
            return
        if probe.adopted:
            # A calibration whose broker died has no confirmed verdict; its
            # group is reaped here and the bench simply stays quarantined.
            return
        if state.calibration is None:
            return
        calibration = state.calibration
        try:
            probe.process.poll()
        except OSError:
            pass
        success = (not probe.adopted and probe.reason == 'exit'
                   and probe.status == 0)
        # The verdict is retained only in memory for the waiting caller: the
        # persisted record is cleared so a failure can be retried and a hard
        # kill can never leave a confirmed-looking calibration behind.
        verdict = 'success' if success else 'failure'
        calibration['verdict'] = verdict
        state.last_verdict = (calibration.get('token'), verdict)
        if success:
            # The group is reaped before this finalisation runs, so the bench
            # is clean and may leave quarantine atomically with the verdict.
            state.quarantine = None
        # Drop the on-disk/persisted calibration slot either way: success
        # leaves quarantine, failure leaves the bench open for an explicit
        # recovery retry.
        state.calibration = None
        self._save_durable_bench(state)
        with state.condition:
            state.condition.notify_all()

    def _settle_unsettled(self, djob, revision):
        """Mark one version unsettled, end the job and quarantine the bench."""
        djob.observations.append(Evidence(revision, _UNSETTLED))
        state = self._bench_state(djob.bench)
        if state.quarantine is None:
            state.quarantine = djob.job
        # Persist the quarantine before the terminal job: a hard kill in
        # between can never leave an unsettled job on a bench that looks free.
        self._save_durable_bench(state)
        self.queue = deque(
            entry for entry in self.queue
            if not (isinstance(entry, tuple) and len(entry) >= 2
                    and entry[0] in ('durable', 'dlook') and entry[1] == djob.job))
        self._finish_durable(djob, 'inconclusive',
                             'durable probe could not confirm a real result')

    def _finish_durable(self, djob, kind, message=None):
        if djob.terminal:
            return
        djob.terminal = True
        djob.kind = kind
        djob.message = message
        self._save_durable_job(djob)
        with djob.condition:
            djob.condition.notify_all()

    def _dispatch_durable(self, djob, revision, state):
        """Advance the endpoint-then-bisect state machine with persisted state."""
        if djob.terminal:
            return
        djob.observations.append(Evidence(revision, state))
        index = djob.revisions.index(revision)
        if djob.awaiting == 'left':
            if state == 'pass':
                djob.awaiting = 'right'
            else:
                self._finish_durable(djob, 'inconclusive',
                                     'endpoints must bracket a passing and failing revision')
                self._save_durable_job(djob)
                return
        elif djob.awaiting == 'right':
            if state == 'fail':
                if djob.bad - djob.good <= 1:
                    self._finish_durable(djob, 'boundary')
                    self._save_durable_job(djob)
                    return
                djob.awaiting = 'search'
            else:
                self._finish_durable(djob, 'inconclusive',
                                     'endpoints must bracket a passing and failing revision')
                self._save_durable_job(djob)
                return
        elif djob.awaiting == 'search':
            if state == 'pass':
                djob.good = index
            else:
                djob.bad = index
            if djob.bad - djob.good <= 1:
                self._finish_durable(djob, 'boundary')
                self._save_durable_job(djob)
                return
        self._save_durable_job(djob)
        nxt = djob.next_revision()
        if nxt is None:
            self._finish_durable(djob, 'boundary')
            self._save_durable_job(djob)
            return
        self.queue.append(('durable', djob.job, nxt))

    def _assign_check(self, entry, now):
        _tag, check_id, side = entry
        check = self.checks.get(check_id)
        if check is None or check.terminal or check.cancelled:
            return
        if check.phase != 'probing' or side not in check.sides or side in check.launched:
            return
        if check.probes.get(side) is not None:
            return
        self.launch_check_probe(check, side, now)

    def next_revision(self, request):
        if request.rollback is not None:
            return request.rollback.next_revision()
        if request.latency is not None:
            return request.latency.next_revision()
        if request.awaiting == 'left':
            return request.revisions[request.good]
        if request.awaiting == 'right':
            return request.revisions[request.bad]
        if request.awaiting == 'search' and request.bad - request.good > 1:
            return request.revisions[(request.good + request.bad) // 2]
        return None

    def launch(self, request, revision, now):
        if request.rollback is not None:
            self.launch_rollback(request, revision, now)
            return
        if request.latency is not None:
            self.launch_latency(request, revision, now)
            return
        index = request.revisions.index(revision)
        args = self._launch_args(request, revision)
        if args is None:
            request.observations.append(Evidence(revision, 'launch error'))
            self.dispatch(request, revision, 'launch error')
            return
        try:
            process = subprocess.Popen(
                args, cwd=request.cwd,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                start_new_session=True, close_fds=True)
        except OSError:
            request.observations.append(Evidence(revision, 'launch error'))
            self.dispatch(request, revision, 'launch error')
            return
        probe = _Probe(request, revision, index, process, now, now + request.timeout)
        request.probe = probe
        self.probes.append(probe)

    def launch_latency(self, request, revision, now):
        search = request.latency
        # Count the attempt and reserve the revision before spawning, so a
        # failed launch still consumes budget and the version is never retried.
        search.note_launch(revision)
        parser = _LatencyParser(search.samples, search.delta_us, search.max_slow,
                                request.latency_dir)
        args = [*request.command, revision]
        try:
            process = subprocess.Popen(
                args, cwd=request.cwd,
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                start_new_session=True, close_fds=True)
        except OSError:
            parser.cleanup()
            observation = LatencyObservation(
                revision, 'launch error', None, None,
                parser.peak_buffer, parser.peak_scratch)
            request.observations.append(observation)
            self.dispatch_latency(request, revision, observation)
            return
        os.set_blocking(process.stdout.fileno(), False)
        index = request.revisions.index(revision)
        probe = _Probe(request, revision, index, process, now,
                       now + request.timeout, latency_parser=parser)
        request.probe = probe
        self.probes.append(probe)
        if self.server is not None:
            self.server.add_reader(
                process.stdout,
                lambda fd, r=request, p=probe: self._read_latency_stdout(r, p, fd))

    def _read_latency_stdout(self, request, probe, fd):
        parser = probe.latency_parser
        if request.terminal or parser is None or parser.done or parser.invalid:
            self._drain_fd(fd.fileno())
            return
        raw_fd = fd.fileno()
        # Drain every byte currently available in this single readiness
        # notification: a large timing stream otherwise refills the pipe
        # between event-loop turns and would pay the loop's scheduling floor
        # once per 32 KiB chunk.  Stop at EAGAIN/EOF or once the parser rejects
        # the stream.
        while True:
            try:
                chunk = os.read(raw_fd, 32 * 1024)
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                probe.stdio_done = True
                parser.invalid = True
                return
            if not chunk:
                probe.stdio_done = True
                return
            parser.feed(chunk)
            if parser.invalid:
                self._drain_fd(raw_fd)
                return

    def _drain_latency_into(self, parser, fd):
        """Read a probe's pipe to EOF, feeding every chunk to the parser.

        Runs at finalisation when the select reader lost the race against the
        process exit; the child is already a zombie so the read reaches EOF
        instead of blocking.  Over-limit or unparseable bytes set the parser's
        invalid flag just as they would on the live path.
        """
        while True:
            try:
                chunk = os.read(fd, 32 * 1024)
            except (BlockingIOError, InterruptedError):
                # No bytes are ready right now; the exited child's remaining
                # data becomes readable on the next iteration.
                time.sleep(0.001)
                continue
            except OSError:
                parser.invalid = True
                return
            if not chunk:
                return
            parser.feed(chunk)
            if parser.invalid:
                # Keep the pipe empty for the group reap but retain nothing.
                self._drain_fd(fd)
                return

    def launch_rollback(self, request, revision, now):
        # Count the attempt and mark the configuration used before spawning, so
        # a launch failure or a timeout still consumes budget and the config is
        # never probed a second time.
        request.rollback.note_launch(revision)
        args = self._launch_args(request, revision)
        if args is None:
            request.observations.append(Evidence(revision, 'launch error'))
            self.dispatch(request, revision, 'launch error')
            return
        try:
            process = subprocess.Popen(
                args, cwd=request.cwd,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                start_new_session=True, close_fds=True)
        except OSError:
            request.observations.append(Evidence(revision, 'launch error'))
            self.dispatch(request, revision, 'launch error')
            return
        probe = _Probe(request, revision, -1, process, now, now + request.timeout)
        request.probe = probe
        self.probes.append(probe)

    def _launch_args(self, request, revision):
        if request.release is None:
            return [*request.command, revision]
        return [sys.executable, '-B', '-c', self._release_script(request.source), revision]

    @staticmethod
    def _release_script(source):
        program = str(Path(source) / 'probe.py')
        manifest = str(Path(source) / 'revisions.json')
        return ('import runpy, sys\n'
                'revision = sys.argv[1]\n'
                f"sys.argv = [{program!r}, {manifest!r}, revision]\n"
                f"runpy.run_path({program!r}, run_name='__main__')\n")

    # -- release-check lifecycle -------------------------------------------

    def _read_recorder(self, check, fd):
        """Drain one recorder stdout chunk into the check's trace store."""
        raw_fd = fd.fileno()
        if check.terminal or check.recorder is None:
            self._drain_fd(raw_fd)
            return
        trace = check.trace
        try:
            chunk = os.read(raw_fd, 65536)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            check.recorder.stdout_done = True
            return
        if not chunk:
            check.recorder.stdout_done = True
            return
        if trace.over_limit:
            # Keep the pipe drained so the process is not blocked by a full
            # pipe; the bytes past trace_limit are retained nowhere.
            return
        accepted = trace.handle(chunk)
        if not accepted:
            # The stream crossed trace_limit: terminate the recorder and any
            # replay probes already running for this check.
            self._abort_check(check)

    @staticmethod
    def _drain_fd(fd):
        try:
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    return
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            return

    def _drain_recorder_into(self, check, fd):
        """Read the recorder pipe to EOF, charging bytes against the trace."""
        trace = check.trace
        while True:
            try:
                chunk = os.read(fd, 65536)
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                return
            if not chunk:
                return
            if trace.over_limit:
                continue
            if not trace.handle(chunk):
                self._abort_check(check)

    def poll_recorders(self, now):
        table = _proc_table(self.proc_root)
        for recorder in list(self.recorders):
            check = recorder.check
            if check.terminal:
                if recorder in self.recorders:
                    self.recorders.remove(recorder)
                continue
            members = _group_members(recorder.leader, table)
            if recorder.phase == 'running':
                if check.cancelled:
                    self._begin_stop_recorder(recorder, 'cancel', now, members)
                elif recorder.process.poll() is not None:
                    recorder.status = recorder.process.returncode
                    self._begin_stop_recorder(recorder, 'exit', now, members)
                elif now >= recorder.deadline:
                    self._begin_stop_recorder(recorder, 'timeout', now, members)
            elif recorder.phase == 'stopping':
                if not members:
                    self.finalize_recorder(recorder)
                elif now >= recorder.term_deadline:
                    self._signal(recorder.leader, signal.SIGKILL)
                    recorder.phase = 'killing'
                    recorder.kill_deadline = now + _KILL_WAIT
            elif recorder.phase == 'killing':
                if not members:
                    self.finalize_recorder(recorder)
                elif now >= recorder.kill_deadline:
                    self._signal(recorder.leader, signal.SIGKILL)
                    recorder.kill_deadline = now + 1.0

    def _begin_stop_recorder(self, recorder, reason, now, members):
        recorder.reason = reason
        recorder.phase = 'stopping'
        recorder.term_deadline = now + _TERM_GRACE
        if not members:
            self.finalize_recorder(recorder)
        else:
            self._signal(recorder.leader, signal.SIGTERM)

    def finalize_recorder(self, recorder):
        try:
            recorder.process.poll()
        except OSError:
            pass
        check = recorder.check
        if recorder in self.recorders:
            self.recorders.remove(recorder)
        if check.terminal:
            if not check.probes and check.recorder is None:
                self._cleanup_check_files(check)
            return
        check.recorder = None
        trace = check.trace
        # Absorb any final bytes still buffered in the recorder pipe before
        # judging the recording (a normal exit may race the EOF notification).
        if not recorder.stdout_done:
            self._drain_recorder_into(check, recorder.process.stdout.fileno())
            recorder.stdout_done = True
        if self.server is not None:
            self.server.remove_reader(recorder.process.stdout)
        try:
            recorder.process.stdout.close()
        except OSError:
            pass
        trace.finish()
        valid = (not check.cancelled and recorder.reason == 'exit'
                 and recorder.status == 0 and not trace.over_limit
                 and trace.total > 0)
        if not valid:
            check.recording_valid = False
            # An invalid recording can never be verified; probes that already
            # launched (over-limit case) are stopped with the rest.
            self._finish_check(check, 'inconclusive')
            return
        check.recording_valid = True
        check.phase = 'probing'
        # Both replay probes enter the shared FIFO behind whatever ordinary
        # probes were already queued; they each take one real slot.
        check.sides = ['control', 'trial']
        self.queue.append(('check', check.id, 'control'))
        self.queue.append(('check', check.id, 'trial'))
        self.assign_waiters(time.monotonic())

    def launch_check_probe(self, check, side, now):
        source = check.source_of(side)
        if source is None:
            # The side never started: its evidence stays None per contract.
            check.evidence[side] = None
            check.take_side(side)
            self._maybe_finish_from_probes(check)
            return
        args = [sys.executable, '-B', '-c', self._release_script(source), check.revision]
        env = dict(os.environ)
        env['REGRESSION_RELEASE_CHECK'] = '1'
        trace = check.trace
        read_fd = write_fd = None
        spool_handle = None
        try:
            if trace.spool_path is not None:
                # Give the child its own read end via pass_fds; the parent
                # closes its copy so the child sees EOF after the whole spool.
                spool_handle = open(trace.spool_path, 'rb')
                read_fd = spool_handle.fileno()
                process = subprocess.Popen(
                    args, cwd=str(self.root), stdin=read_fd,
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                    env=env, start_new_session=True, close_fds=True,
                    pass_fds=(read_fd,))
            else:
                read_fd, write_fd = os.pipe()
                process = subprocess.Popen(
                    args, cwd=str(self.root), stdin=read_fd,
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                    env=env, start_new_session=True, close_fds=True,
                    pass_fds=(read_fd,))
        except OSError:
            if spool_handle is not None:
                spool_handle.close()
            if read_fd is not None and trace.spool_path is None:
                os.close(read_fd)
            if write_fd is not None:
                os.close(write_fd)
            # The probe never started: its evidence stays None.
            check.evidence[side] = None
            check.take_side(side)
            self._maybe_finish_from_probes(check)
            return
        # The parent only needs the write end (memory mode) or neither end.
        if spool_handle is not None:
            spool_handle.close()
        if read_fd is not None and trace.spool_path is None:
            os.close(read_fd)
        os.set_blocking(process.stdout.fileno(), False)
        probe = _Probe(None, check.revision, -1, process, now,
                       now + check.timeout, check=check, side=side)
        check.probes[side] = probe
        check.launched.add(side)
        check.take_side(side)
        self.probes.append(probe)
        if self.server is not None:
            self.server.add_reader(
                process.stdout,
                lambda fd, c=check, s=side: self._read_check_stdout(c, s, fd))
        if write_fd is not None:
            # In-memory trace: pump exactly the recorded bytes through the
            # pipe.  One memoryview over the retained trace buffer is the only
            # extra user-space copy; closing the write end delivers EOF.
            stdin_file = os.fdopen(write_fd, 'wb', buffering=0)
            os.set_blocking(write_fd, False)
            probe.stdin_view = memoryview(trace.memory)
            probe.stdin_file = stdin_file
            if self.server is not None:
                self.server.add_writer(
                    stdin_file,
                    lambda fd, c=check, s=side: self._pump_check_stdin(c, s, fd))
            else:
                stdin_file.close()

    def _pump_check_stdin(self, check, side, fd):
        raw_fd = fd.fileno()
        if check.terminal or check.cancelled:
            self._close_writer(fd)
            return
        probe = check.probes.get(side)
        if probe is None:
            self._close_writer(fd)
            return
        payload = probe.stdin_view
        try:
            if not payload:
                self._close_writer(fd)
                return
            written = os.write(raw_fd, payload[:65536])
            if written <= 0:
                self._close_writer(fd)
                return
            probe.stdin_view = payload[written:]
            if not probe.stdin_view:
                self._close_writer(fd)
        except (BrokenPipeError, ConnectionResetError):
            # The probe exited early (for example after a partial read); drop
            # the rest of its input without disturbing the other side.
            self._close_writer(fd)
        except (BlockingIOError, InterruptedError):
            pass
        except OSError:
            self._close_writer(fd)

    def _close_writer(self, fd):
        if self.server is not None:
            self.server.remove_writer(fd)
        try:
            fd.close()
        except OSError:
            pass

    def _read_check_stdout(self, check, side, fd):
        raw_fd = fd.fileno()
        probe = check.probes.get(side)
        if probe is None or check.terminal:
            self._drain_fd(raw_fd)
            return
        try:
            chunk = os.read(raw_fd, 65536)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            probe.stdio_done = True
            return
        if not chunk:
            probe.stdio_done = True
            return
        if len(probe.stdout_buf) >= _RECEIPT_MAX_BYTES:
            probe.output_limit = True
            return
        room = _RECEIPT_MAX_BYTES - len(probe.stdout_buf)
        probe.stdout_buf.extend(chunk[:room])
        if len(chunk) > room:
            probe.output_limit = True

    def finalize_check_probe(self, probe):
        try:
            probe.process.poll()
        except OSError:
            pass
        if probe in self.probes:
            self.probes.remove(probe)
        check = probe.check
        check.probes.pop(probe.side, None)
        # Close any stdin pump still attached to an early-exiting probe.
        if probe.stdin_file is not None:
            self._close_writer(probe.stdin_file)
            probe.stdin_file = None
            probe.stdin_view = None
        if not probe.stdio_done:
            self._drain_fd(probe.process.stdout.fileno())
            probe.stdio_done = True
        if self.server is not None:
            self.server.remove_reader(probe.process.stdout)
        try:
            probe.process.stdout.close()
        except OSError:
            pass
        if check.terminal:
            if not check.probes and check.recorder is None:
                self._cleanup_check_files(check)
            return
        state = 'timeout' if probe.reason == 'timeout' else self._classify(probe.status)
        receipt_bytes, digest = self._parse_receipt(probe)
        check.evidence[probe.side] = ProbeEvidence(
            state, receipt_bytes, digest, output_limit=probe.output_limit)
        self._maybe_finish_from_probes(check)

    def _parse_receipt(self, probe):
        if probe.output_limit:
            return None, None
        raw = bytes(probe.stdout_buf)
        if not raw:
            return None, None
        try:
            receipt = json.loads(raw.decode('utf-8'))
        except (ValueError, UnicodeDecodeError):
            return None, None
        if not isinstance(receipt, dict):
            return None, None
        count = receipt.get('bytes')
        digest = receipt.get('sha256')
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            count = None
        if not isinstance(digest, str) or len(digest) != 64:
            digest = None
        elif any(ch not in '0123456789abcdef' for ch in digest):
            digest = None
        return count, digest

    def _maybe_finish_from_probes(self, check):
        if check.terminal or check.phase != 'probing':
            return
        # Every side that could launch has produced evidence (or failed to
        # launch); a side still queued or running keeps the check open.
        if check.probes or check.sides:
            return
        status = self._verdict(check)
        self._finish_check(check, status)

    def _verdict(self, check):
        if not check.recording_valid:
            return 'inconclusive'
        trace = check.trace
        control = check.evidence['control']
        trial = check.evidence['trial']
        if control is None or trial is None:
            return 'inconclusive'
        matches = (
            control.bytes == trace.total and control.sha256 == trace.sha.hexdigest()
            and trial.bytes == trace.total and trial.sha256 == trace.sha.hexdigest())
        if not matches or control.result != 'pass':
            return 'inconclusive'
        if trial.result == 'pass':
            return 'approved'
        if trial.result == 'fail':
            return 'regressed'
        return 'inconclusive'

    def _abort_check(self, check):
        """Stop every process still owned by a check (recorder + probes)."""
        if check.recorder is not None and check.recorder.phase == 'running':
            self._signal(check.recorder.leader, signal.SIGTERM)
            check.recorder.phase = 'stopping'
            check.recorder.term_deadline = time.monotonic() + _TERM_GRACE
            check.recorder.reason = check.recorder.reason or 'cancel'
        for probe in list(check.probes.values()):
            # Closing stdin unblocks a probe parked on a full input pipe.
            if probe.stdin_file is not None:
                self._close_writer(probe.stdin_file)
                probe.stdin_file = None
                probe.stdin_view = None
            if probe.phase == 'running':
                probe.abandoned = True
                probe.reason = probe.reason or 'cancel'
                self._signal(probe.leader, signal.SIGTERM)
                probe.phase = 'stopping'
                probe.term_deadline = time.monotonic() + _TERM_GRACE

    def _finish_check(self, check, status):
        if check.terminal:
            return
        check.terminal = True
        check.status = status
        check.phase = 'terminal'
        check.finished_at = time.monotonic()
        # Remove any still-queued probe entries for this check.
        self.queue = deque(entry for entry in self.queue
                           if not (isinstance(entry, tuple) and entry
                                   and entry[0] == 'check' and entry[1] == check.id))
        # Reap anything still running so its slot is freed promptly.  The
        # spool is removed only after the last probe process is reaped, so a
        # running child never loses its input file mid-read.
        self._abort_check(check)
        if not check.probes and check.recorder is None:
            self._cleanup_check_files(check)
        with check.condition:
            check.condition.notify_all()
        self.prune()

    def _cleanup_check_files(self, check):
        check.trace.cleanup()
        try:
            shutil.rmtree(check.spool_dir, ignore_errors=True)
        except OSError:
            pass

    def check_result_reply(self, message):
        try:
            check = self._lookup_check(message)
        except KeyError as error:
            return {'ok': False, 'kind': 'error', 'message': error.args[0]}
        if not check.terminal:
            return None
        if check.cancelled:
            return {'ok': True, 'kind': 'cancelled'}
        trace = check.trace
        reply = {
            'ok': True, 'kind': 'release_check', 'status': check.status,
            'base': check.base, 'candidate': check.candidate,
            'revision': check.revision,
            'trace_bytes': trace.total if check.recording_valid else None,
            'sha256': trace.sha.hexdigest() if check.recording_valid else None,
            'peak_buffer_bytes': trace.peak_buffer,
            'peak_spool_bytes': trace.peak_spool,
        }
        for side in ('control', 'trial'):
            evidence = check.evidence[side]
            if evidence is None:
                reply[side] = None
            else:
                reply[side] = {'result': evidence.result, 'bytes': evidence.bytes,
                               'sha256': evidence.sha256,
                               'output_limit': evidence.output_limit}
        return reply

    # -- probe lifecycle ----------------------------------------------------

    def poll_probes(self, now):
        table = _proc_table(self.proc_root)
        members = {probe.leader: _group_members(probe.leader, table) for probe in self.probes}
        for probe in list(self.probes):
            is_check = probe.check is not None
            waits_for_stdout = (is_check or probe.durable == 'dlook'
                                or probe.latency_parser is not None)
            if waits_for_stdout and probe.phase == 'running' and not probe.abandoned and now < probe.deadline:
                # A probe that reports over a pipe waits for that pipe to
                # reach EOF before finalisation; cancellation and its timeout
                # still take effect below, even when the probe writes nothing.
                if not probe.stdio_done and probe.process.poll() is None:
                    continue
            if probe.phase == 'running':
                if probe.abandoned:
                    self._begin_stop(probe, 'cancel', None, now, members[probe.leader])
                elif probe.process.poll() is not None:
                    probe.status = probe.process.returncode
                    self._begin_stop(probe, 'exit', probe.status, now, members[probe.leader])
                elif now >= probe.deadline:
                    self._begin_stop(probe, 'timeout', None, now, members[probe.leader])
            elif probe.phase == 'stopping':
                if not members[probe.leader]:
                    self.finalize_probe(probe)
                elif now >= probe.term_deadline:
                    self._signal(probe.leader, signal.SIGKILL)
                    probe.phase = 'killing'
                    probe.kill_deadline = now + _KILL_WAIT
            elif probe.phase == 'killing':
                if not members[probe.leader]:
                    self.finalize_probe(probe)
                elif now >= probe.kill_deadline:
                    self._signal(probe.leader, signal.SIGKILL)
                    probe.kill_deadline = now + 1.0

    def _begin_stop(self, probe, reason, status, now, members):
        probe.reason = reason
        probe.status = status
        probe.phase = 'stopping'
        probe.term_deadline = now + _TERM_GRACE
        if not members:
            self.finalize_probe(probe)
        else:
            self._signal(probe.leader, signal.SIGTERM)

    @staticmethod
    def _signal(leader, sig):
        try:
            os.killpg(leader, sig)
        except (ProcessLookupError, PermissionError, OSError):
            pass

    def finalize_probe(self, probe):
        try:
            probe.process.poll()
        except OSError:
            pass
        if probe in self.probes:
            self.probes.remove(probe)
        if probe.check is not None:
            self.finalize_check_probe(probe)
            return
        if probe.durable is not None:
            self.finalize_durable_probe(probe)
            # Releasing the slot may admit the next shared-FIFO entry at once.
            self.assign_waiters(time.monotonic())
            return
        if probe.latency_parser is not None:
            self.finalize_latency_probe(probe)
            self.assign_waiters(time.monotonic())
            return
        request = probe.request
        request.probe = None
        if request.terminal:
            return
        if request.cancelled or probe.abandoned:
            self.finish_cancelled(request)
            return
        state = 'timeout' if probe.reason == 'timeout' else self._classify(probe.status)
        request.observations.append(Evidence(probe.revision, state))
        self.dispatch(request, probe.revision, state)

    def finalize_latency_probe(self, probe):
        request = probe.request
        parser = probe.latency_parser
        try:
            probe.process.poll()
        except OSError:
            pass
        if probe in self.probes:
            self.probes.remove(probe)
        if self.server is not None:
            self.server.remove_reader(probe.process.stdout)
        try:
            if not probe.stdio_done and not probe.abandoned:
                if probe.reason == 'exit' and probe.status == 0:
                    # A normal exit can race the select reader with bytes still
                    # buffered in the pipe; feed the remainder to the parser up
                    # to EOF instead of discarding it.
                    self._drain_latency_into(parser, probe.process.stdout.fileno())
                else:
                    # Timeout/cancellation/odd exit: the stream is not judged,
                    # so just clear the pipe so the group reap never blocks.
                    self._drain_fd(probe.process.stdout.fileno())
                probe.stdio_done = True
            try:
                probe.process.stdout.close()
            except OSError:
                pass
            if request.terminal:
                return
            if request.cancelled or probe.abandoned:
                # A cancel owns the verdict: the partial stream is discarded
                # and the request terminates as cancelled without an evidence
                # entry from the interrupted probe.
                request.probe = None
                self.finish_cancelled(request)
                return
            if probe.reason == 'timeout':
                result = parser._result()
                state = 'timeout'
            elif probe.reason == 'exit':
                returncode = probe.status
                if returncode == 0:
                    result = parser.finish()
                    state = result.result
                else:
                    parser.cleanup()
                    result = parser._result()
                    state = f'exit {returncode}'
            else:
                parser.cleanup()
                result = parser._result()
                state = probe.reason or 'launch error'
        finally:
            # Every temp file this probe created is gone by finalisation.
            parser.cleanup()
        observation = LatencyObservation(
            probe.revision, state, result.pairs, result.slow,
            result.peak_buffer_bytes, result.peak_scratch_bytes)
        request.probe = None
        request.observations.append(observation)
        self.dispatch_latency(request, probe.revision, observation)

    def dispatch_latency(self, request, revision, observation):
        if request.terminal or request.cancelled:
            return
        search = request.latency
        terminal = search.record(revision, observation.result)
        if terminal is not None:
            self.finish(request, terminal, search.message)
            return
        if search.next_revision() is None:
            # Defensive backstop: record() should already have terminated.
            self.finish(request, 'latency_inconclusive',
                        'no untested version can continue the latency search')
            return
        request.pending = True
        self.queue.append(request.id)

    @staticmethod
    def _classify(returncode):
        return {0: 'pass', 1: 'fail'}.get(returncode, f'exit {returncode}')

    def dispatch(self, request, revision, state):
        if request.terminal or request.cancelled:
            return
        if request.rollback is not None:
            self._dispatch_rollback(request, revision, state)
            return
        if state not in ('pass', 'fail'):
            self.finish(request, 'inconclusive', 'probe did not classify revision')
            return
        index = request.revisions.index(revision)
        if request.awaiting == 'left':
            if state == 'pass':
                request.awaiting = 'right'
            else:
                self.finish(request, 'inconclusive',
                            'endpoints must bracket a passing and failing revision')
                return
        elif request.awaiting == 'right':
            if state == 'fail':
                if request.bad - request.good <= 1:
                    self.finish(request, 'boundary')
                    return
                request.awaiting = 'search'
            else:
                self.finish(request, 'inconclusive',
                            'endpoints must bracket a passing and failing revision')
                return
        elif request.awaiting == 'search':
            if state == 'pass':
                request.good = index
            else:
                request.bad = index
            if request.bad - request.good <= 1:
                self.finish(request, 'boundary')
                return
        else:
            self.finish(request, 'inconclusive', 'localization made no progress')
            return
        request.pending = True
        self.queue.append(request.id)

    def _dispatch_rollback(self, request, revision, state):
        # The Evidence for this result was already appended to the request.
        search = request.rollback
        search.advance(request.observations)
        terminal = search.terminal_kind
        if terminal == 'rollback':
            request.kept = search.kept
            self.finish(request, 'rollback')
        elif terminal == 'contradiction':
            self.finish(request, 'contradiction', search.message)
        elif terminal == 'inconclusive':
            self.finish(request, 'inconclusive', search.message)
        else:
            request.pending = True
            self.queue.append(request.id)

    # -- terminal states ----------------------------------------------------

    def finish(self, request, kind, message=None):
        if request.terminal:
            return
        request.terminal = True
        request.kind = kind
        request.message = message
        request.pending = False
        request.finished_at = time.monotonic()
        if request.latency_dir is not None:
            shutil.rmtree(request.latency_dir, ignore_errors=True)
            request.latency_dir = None
        with request.condition:
            request.condition.notify_all()
        self.prune()

    def finish_cancelled(self, request):
        self.finish(request, 'cancelled', 'localization cancelled')

    def cleanup_owners(self, now):
        # A live owner (for example one parked in a ``publish_release`` read)
        # keeps its accepted requests; a vanished owner is taken over promptly.
        # Durable localizations are deliberately absent here: an owner exiting
        # after acceptance never withdraws the order.
        for request in list(self.requests.values()):
            if request.terminal or request.cancelled:
                continue
            info = _proc_info(request.owner_pid, self.proc_root)
            if _running_state(info):
                continue
            request.cancelled = True
            request.pending = False
            if request.probe is None:
                self.finish_cancelled(request)
            else:
                request.probe.abandoned = True
        # A vanished check owner cancels the check; the bound generations and
        # any evidence already gathered stay until the processes are reaped.
        for check in list(self.checks.values()):
            if check.terminal or check.cancelled:
                continue
            info = _proc_info(check.owner_pid, self.proc_root)
            if _running_state(info):
                continue
            check.cancelled = True
            self._abort_check(check)

    def terminate(self):
        for probe in self.probes:
            self._signal(probe.leader, signal.SIGKILL)
        for recorder in self.recorders:
            self._signal(recorder.leader, signal.SIGKILL)

    def expire(self, now):
        for request_id, request in list(self.requests.items()):
            if (request.terminal and request.finished_at is not None
                    and now - request.finished_at > _FINISHED_TTL):
                with request.condition:
                    request.condition.notify_all()
                del self.requests[request_id]
        for check_id, check in list(self.checks.items()):
            if (check.terminal and check.finished_at is not None
                    and now - check.finished_at > _CHECK_FINISHED_TTL):
                with check.condition:
                    check.condition.notify_all()
                del self.checks[check_id]

    def has_work(self):
        return (bool(self.probes) or self.publishing is not None
                or bool(self.recorders)
                or any(not req.terminal for req in self.requests.values())
                or any(not check.terminal for check in self.checks.values())
                or any(not djob.terminal for djob in self.durable_jobs.values())
                or any(state.calibration is not None
                       for state in self.durable_benches.values()))

    def next_wakeup(self, now):
        wakeups = []
        for probe in self.probes:
            if probe.phase == 'running':
                wakeups.append(probe.deadline)
            elif probe.phase == 'stopping':
                wakeups.append(probe.term_deadline)
            elif probe.phase == 'killing':
                wakeups.append(probe.kill_deadline)
        for recorder in self.recorders:
            if recorder.phase == 'running':
                wakeups.append(recorder.deadline)
            elif recorder.phase == 'stopping':
                wakeups.append(recorder.term_deadline)
            elif recorder.phase == 'killing':
                wakeups.append(recorder.kill_deadline)
        if self.probes or self.recorders:
            wakeups.append(now + 0.02)
        if wakeups:
            return max(0.0, min(wakeups) - now)
        return 0.5


class _Server:
    def __init__(self, root):
        root = Path(root)
        capacity_file = root / '.capacity'
        self.root = root
        self.broker = _Broker(root, int(capacity_file.read_text(encoding='ascii').strip()))
        self.broker.server = self
        self.connections = {}
        self.waiters = []
        # Non-blocking pipe fds feeding release-check traffic: fd -> callback.
        self.readers = {}
        self.writers = {}
        self.last_activity = time.monotonic()
        self.stop = False

    def add_reader(self, fd, callback):
        self.readers[fd.fileno()] = (fd, callback)

    @staticmethod
    def _key(fd):
        try:
            return fd.fileno()
        except (OSError, ValueError):
            return None

    def remove_reader(self, fd):
        key = self._key(fd)
        if key is not None:
            self.readers.pop(key, None)

    def add_writer(self, fd, callback):
        self.writers[fd.fileno()] = (fd, callback)

    def remove_writer(self, fd):
        key = self._key(fd)
        if key is not None:
            self.writers.pop(key, None)

    def serve(self):
        path = self.root / '.control.sock'
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(str(path))
        os.chmod(path, 0o600)
        listener.listen(64)
        listener.setblocking(False)
        try:
            while not self.stop:
                now = time.monotonic()
                self.broker.cleanup_owners(now)
                self.broker.poll_recorders(now)
                self.broker.poll_probes(now)
                self.broker.assign_waiters(now)
                self.broker.expire(now)
                self.flush_waiters(now)
                if self.should_exit(now):
                    break
                timeout = self.broker.next_wakeup(now)
                if self.waiters:
                    deadlines = [deadline for _, _, deadline in self.waiters if deadline is not None]
                    if deadlines:
                        timeout = min(timeout, max(0.0, min(deadlines) - now))
                watch_read = [listener, *self.connections,
                              *(fd for fd, _cb in self.readers.values())]
                watch_write = [fd for fd, _cb in self.writers.values()]
                try:
                    _dt0 = time.monotonic()
                    readable, writable, _ = select.select(
                        watch_read, watch_write, [], min(timeout, 1.0))
                    if os.environ.get('LATENCY_DEBUG'):
                        nlat = sum(1 for f, _c in self.readers.values())
                        with open(os.environ['LATENCY_DEBUG'], 'a') as _df:
                            _df.write('wait=%.4fs nread=%d readers=%d watch=%d\n' % (
                                time.monotonic() - _dt0, len(readable),
                                nlat, len(watch_read)))
                except InterruptedError:
                    continue
                except OSError:
                    continue
                if listener in readable:
                    self.accept(listener)
                for fd in list(readable):
                    if fd is listener:
                        continue
                    if fd in self.connections:
                        self.read_connection(fd)
                    else:
                        entry = self.readers.get(fd.fileno())
                        if entry is not None:
                            try:
                                entry[1](fd)
                            except OSError:
                                self.remove_reader(fd)
                for fd in list(writable):
                    entry = self.writers.get(fd.fileno())
                    if entry is not None:
                        try:
                            entry[1](fd)
                        except OSError:
                            self.remove_writer(fd)
        finally:
            self.broker.terminate()
            for fd, _callback in list(self.readers.values()):
                try:
                    fd.close()
                except OSError:
                    pass
            for fd, _callback in list(self.writers.values()):
                try:
                    fd.close()
                except OSError:
                    pass
            for connection in list(self.connections):
                try:
                    connection.close()
                except OSError:
                    pass
            try:
                listener.close()
            except OSError:
                pass
            try:
                path.unlink()
            except OSError:
                pass

    def should_exit(self, now):
        if self.broker.has_work() or self.connections or self.waiters:
            return False
        return now - self.last_activity > _IDLE_SECONDS

    def accept(self, listener):
        while True:
            try:
                connection, _ = listener.accept()
            except BlockingIOError:
                return
            except OSError:
                return
            connection.setblocking(True)
            connection.settimeout(5.0)
            self.connections[connection] = bytearray()
            self.last_activity = time.monotonic()

    def read_connection(self, connection):
        buffer = self.connections.get(connection)
        if buffer is None:
            return
        try:
            chunk = connection.recv(65536)
        except socket.timeout:
            self.drop(connection)
            return
        except OSError:
            self.drop(connection)
            return
        if not chunk:
            self.drop(connection)
            return
        buffer.extend(chunk)
        while b'\n' in buffer:
            line, _, rest = bytes(buffer).partition(b'\n')
            buffer.clear()
            buffer.extend(rest)
            try:
                message = json.loads(line)
            except ValueError:
                self.reply(connection, {'ok': False, 'kind': 'error', 'message': 'invalid request'})
                continue
            self.process(connection, message)

    def process(self, connection, message):
        self.last_activity = time.monotonic()
        if message.get('op') == 'result':
            reply = self.broker.result_reply(message)
            if reply is not None:
                self.reply(connection, reply)
                return
            wait_timeout = message.get('wait_timeout')
            if wait_timeout is not None:
                if isinstance(wait_timeout, bool) or not isinstance(wait_timeout, (int, float)) or wait_timeout < 0:
                    self.reply(connection, {'ok': False, 'kind': 'value',
                                            'message': 'wait_timeout must be non-negative or None'})
                    return
                deadline = time.monotonic() + float(wait_timeout)
                if float(wait_timeout) == 0:
                    self.reply(connection, {'ok': False, 'kind': 'wait_timeout',
                                            'message': 'timed out waiting for localization result'})
                    return
            else:
                deadline = None
            self.waiters.append((connection, message, deadline))
            return
        if message.get('op') == 'durable_result':
            reply = self.broker.durable_result_reply(message)
            if reply is not None:
                self.reply(connection, reply)
                return
            wait_timeout = message.get('wait_timeout')
            if wait_timeout is not None:
                if isinstance(wait_timeout, bool) or not isinstance(wait_timeout, (int, float)) or wait_timeout < 0:
                    self.reply(connection, {'ok': False, 'kind': 'value',
                                            'message': 'wait_timeout must be non-negative or None'})
                    return
                deadline = time.monotonic() + float(wait_timeout)
                if float(wait_timeout) == 0:
                    self.reply(connection, {'ok': False, 'kind': 'wait_timeout',
                                            'message': 'timed out waiting for durable localization result'})
                    return
            else:
                deadline = None
            self.waiters.append((connection, message, deadline))
            return
        if message.get('op') == 'recover_status':
            reply = self.broker._recover_status(message)
            if reply is not None:
                self.reply(connection, reply)
                return
            wait_timeout = message.get('wait_timeout')
            if wait_timeout is not None:
                if isinstance(wait_timeout, bool) or not isinstance(wait_timeout, (int, float)) or wait_timeout < 0:
                    self.reply(connection, {'ok': False, 'kind': 'value',
                                            'message': 'wait_timeout must be non-negative or None'})
                    return
                deadline = time.monotonic() + float(wait_timeout)
            else:
                deadline = None
            self.waiters.append((connection, message, deadline))
            return
        if message.get('op') == 'check_result':
            reply = self.broker.check_result_reply(message)
            if reply is not None:
                self.reply(connection, reply)
                return
            wait_timeout = message.get('wait_timeout')
            if wait_timeout is not None:
                if isinstance(wait_timeout, bool) or not isinstance(wait_timeout, (int, float)) or wait_timeout < 0:
                    self.reply(connection, {'ok': False, 'kind': 'value',
                                            'message': 'wait_timeout must be non-negative or None'})
                    return
                deadline = time.monotonic() + float(wait_timeout)
                if float(wait_timeout) == 0:
                    self.reply(connection, {'ok': False, 'kind': 'wait_timeout',
                                            'message': 'timed out waiting for release-check result'})
                    return
            else:
                deadline = None
            self.waiters.append((connection, message, deadline))
            return
        try:
            reply = self.broker.handle(message)
        except Exception as error:  # noqa: BLE001 - keep the broker serving
            reply = {'ok': False, 'kind': 'error',
                     'message': f'pool operation failed: {error}'}
        self.reply(connection, reply)

    def flush_waiters(self, now):
        remaining = []
        for connection, message, deadline in self.waiters:
            if connection not in self.connections:
                continue
            if message.get('op') == 'check_result':
                reply = self.broker.check_result_reply(message)
                timeout_message = 'timed out waiting for release-check result'
            elif message.get('op') == 'durable_result':
                reply = self.broker.durable_result_reply(message)
                timeout_message = 'timed out waiting for durable localization result'
            elif message.get('op') == 'recover_status':
                reply = self.broker._recover_status(message)
                timeout_message = 'timed out waiting for bench calibration'
            else:
                reply = self.broker.result_reply(message)
                timeout_message = 'timed out waiting for localization result'
            if reply is not None:
                self.reply(connection, reply)
            elif deadline is not None and now >= deadline:
                self.reply(connection, {'ok': False, 'kind': 'wait_timeout',
                                        'message': timeout_message})
            else:
                remaining.append((connection, message, deadline))
        self.waiters = remaining

    def reply(self, connection, reply):
        if connection not in self.connections:
            return
        try:
            connection.sendall(json.dumps(reply, separators=(',', ':')).encode('utf-8') + b'\n')
        except OSError:
            self.drop(connection)

    def drop(self, connection):
        self.connections.pop(connection, None)
        try:
            connection.close()
        except OSError:
            pass


def _broker_main(root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    lock_fd = os.open(root / '.broker.lock', os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        server = _Server(root)

        def stop(_signum, _frame):
            server.stop = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        server.serve()
    finally:
        try:
            os.close(lock_fd)
        except OSError:
            pass


if __name__ == '__main__' and sys.argv[1:2] == ['--broker']:
    _broker_main(sys.argv[2])
    raise SystemExit(0)
