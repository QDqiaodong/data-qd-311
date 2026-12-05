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
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Evidence:
    revision: str
    result: str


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


_MAX_RELEASE_DATA = 1024 * 1024
_MAX_RELEASE_LIMIT = 32 * 1024 * 1024
_MIN_RELEASE_LIMIT = 2
_RELEASE_CHUNK = 64 * 1024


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

    def __init__(self, pool, manifest, program, manifest_size, program_size, byte_limit):
        self._root = pool._root
        self._manifest_source = manifest
        self._program_source = program
        self._manifest_size = manifest_size
        self._program_size = program_size
        self._byte_limit = byte_limit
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
        })
        self._reject(reply)
        try:
            self._receive()
            completed = _rpc(self._root, {
                'op': 'publish_finish', 'token': self._token,
                'manifest_name': self._manifest_name,
                'program_name': self._program_name,
                'ident': self._ident,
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
                 'phase', 'status', 'reason', 'term_deadline', 'kill_deadline', 'abandoned')

    def __init__(self, request, revision, index, process, started, deadline):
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
                 'release', 'source', 'rollback', 'kept')

    def __init__(self, request_id, token, revisions, command, timeout, owner_pid, cwd,
                 release=None, generation=None, rollback=None):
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


class _Broker:
    def __init__(self, root, slots):
        self.root = root
        self.proc_root = Path('/proc')
        self.slots = slots
        self.requests = {}
        self.order = 0
        self.queue = deque()
        self.probes = []
        self.generations = {item['ident']: item for item in self._load_generations()}
        self.active = self._load_active()
        if self.active not in self.generations:
            self.active = None
        self.limit = self._load_limit()
        self.source = None
        self.publishing = None

    # -- persisted release state -------------------------------------------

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
        return False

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
            if ident == self.active or self.in_use(ident):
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

    # -- publishing --------------------------------------------------------

    def _publish_start(self, message):
        try:
            manifest_size = _release_size(message.get('manifest_size'), 'manifest')
            program_size = _release_size(message.get('program_size'), 'program')
            byte_limit = _release_limit(message.get('byte_limit'))
            token = message.get('token')
            owner_pid = message.get('owner_pid')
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
                           'inflight': manifest_size + program_size}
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
        generation = {'ident': ident, 'source': source,
                      'versions': sorted(parsed)}
        self.generations[ident] = generation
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
        if operation == 'cancel':
            return self._cancel(message)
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
        if operation == 'result':
            raise AssertionError('result is handled by the server loop')
        return {'ok': False, 'kind': 'error', 'message': 'unknown pool operation'}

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

    def result_reply(self, message):
        try:
            request = self._lookup(message)
        except KeyError as error:
            return {'ok': False, 'kind': 'error', 'message': error.args[0]}
        if not request.terminal:
            return None
        return self._compose(request)

    def _compose(self, request):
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
        return len(self.probes)

    def assign_waiters(self, now):
        while self.occupied() < self.slots and self.queue:
            request_id = self.queue.popleft()
            request = self.requests.get(request_id)
            if request is None or request.terminal or request.cancelled:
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
                elif request.awaiting == 'search' and request.bad - request.good <= 1:
                    self.finish(request, 'boundary')
                continue
            request.pending = False
            self.launch(request, revision, now)

    def next_revision(self, request):
        if request.rollback is not None:
            return request.rollback.next_revision()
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

    # -- probe lifecycle ----------------------------------------------------

    def poll_probes(self, now):
        table = _proc_table(self.proc_root)
        members = {probe.leader: _group_members(probe.leader, table) for probe in self.probes}
        for probe in list(self.probes):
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
        with request.condition:
            request.condition.notify_all()
        self.prune()

    def finish_cancelled(self, request):
        self.finish(request, 'cancelled', 'localization cancelled')

    def cleanup_owners(self, now):
        # A live owner (for example one parked in a ``publish_release`` read)
        # keeps its accepted requests; a vanished owner is taken over promptly.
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

    def terminate(self):
        for probe in self.probes:
            self._signal(probe.leader, signal.SIGKILL)

    def expire(self, now):
        for request_id, request in list(self.requests.items()):
            if (request.terminal and request.finished_at is not None
                    and now - request.finished_at > _FINISHED_TTL):
                with request.condition:
                    request.condition.notify_all()
                del self.requests[request_id]

    def has_work(self):
        return (bool(self.probes) or self.publishing is not None
                or any(not req.terminal for req in self.requests.values()))

    def next_wakeup(self, now):
        wakeups = []
        for probe in self.probes:
            if probe.phase == 'running':
                wakeups.append(probe.deadline)
            elif probe.phase == 'stopping':
                wakeups.append(probe.term_deadline)
            elif probe.phase == 'killing':
                wakeups.append(probe.kill_deadline)
        if self.probes:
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
        self.connections = {}
        self.waiters = []
        self.last_activity = time.monotonic()
        self.stop = False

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
                try:
                    readable, _, _ = select.select([listener, *self.connections], [], [], min(timeout, 1.0))
                except InterruptedError:
                    continue
                if listener in readable:
                    self.accept(listener)
                for connection in [c for c in readable if c is not listener]:
                    self.read_connection(connection)
        finally:
            self.broker.terminate()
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
            reply = self.broker.result_reply(message)
            if reply is not None:
                self.reply(connection, reply)
            elif deadline is not None and now >= deadline:
                self.reply(connection, {'ok': False, 'kind': 'wait_timeout',
                                        'message': 'timed out waiting for localization result'})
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
