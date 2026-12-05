"""Find an adjacent pass/fail boundary using real process exit results.

``locate`` is the original single-process entry point.  ``ProbePool`` adds a
host-local pool shared by independent Python processes: probe slots, queued
probes and probe process groups are owned by a small broker process, so a
caller that disappears cannot strand a slot or leave a probe running.
"""
import fcntl
import json
import os
import select
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from collections import deque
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


class Inconclusive(ValueError):
    def __init__(self, message, observations):
        super().__init__(message)
        self.observations = tuple(observations)


class Cancelled(Exception):
    """A pool request was cancelled before it could produce a boundary."""

    def __init__(self, message='localization cancelled', observations=()):
        super().__init__(message)
        self.observations = tuple(observations)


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
            return ProbeHandle(self._root, reply['request'], message['token'])
        if reply.get('kind') == 'runtime':
            raise RuntimeError(reply.get('message', 'pool rejected the request'))
        raise ValueError(reply.get('message', 'pool rejected the request'))


class ProbeHandle:
    """An independent handle for one accepted localization request."""

    def __init__(self, root, request_id, token):
        self._root = root
        self._request_id = request_id
        self._token = token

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


class _Request:
    __slots__ = ('id', 'token', 'revisions', 'command', 'timeout', 'owner_pid', 'cwd',
                 'observations', 'good', 'bad', 'awaiting', 'probe', 'pending',
                 'cancelled', 'terminal', 'kind', 'message', 'finished_at', 'condition')

    def __init__(self, request_id, token, revisions, command, timeout, owner_pid, cwd):
        self.id = request_id
        self.token = token
        self.revisions = revisions
        self.command = command
        self.timeout = timeout
        self.owner_pid = owner_pid
        self.cwd = cwd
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


class _Broker:
    def __init__(self, root, slots):
        self.root = root
        self.proc_root = Path('/proc')
        self.slots = slots
        self.requests = {}
        self.order = 0
        self.queue = deque()
        self.probes = []

    # -- request intake -----------------------------------------------------

    def handle(self, message):
        operation = message.get('op')
        if operation == 'submit':
            return self._submit(message)
        if operation == 'cancel':
            return self._cancel(message)
        if operation == 'result':
            raise AssertionError('result is handled by the server loop')
        return {'ok': False, 'kind': 'error', 'message': 'unknown pool operation'}

    def _submit(self, message):
        try:
            revisions = _pool_revisions(message.get('revisions'))
            command = _pool_command(message.get('command'))
            timeout = message.get('timeout')
            if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
                raise ValueError('probe timeout must be a positive number')
            owner_pid = message.get('owner_pid')
            cwd = message.get('cwd')
            token = message.get('token')
            if not isinstance(owner_pid, int) or isinstance(owner_pid, bool) or owner_pid <= 0:
                raise ValueError('invalid owner pid')
            if not isinstance(cwd, str) or not os.path.isdir(cwd):
                cwd = str(self.root)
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
        elif request.kind in ('inconclusive', 'cancelled'):
            reply['message'] = request.message
        return reply

    # -- scheduling ---------------------------------------------------------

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
                if request.awaiting == 'search' and request.bad - request.good <= 1:
                    self.finish(request, 'boundary')
                continue
            request.pending = False
            self.launch(request, revision, now)

    def next_revision(self, request):
        if request.awaiting == 'left':
            return request.revisions[request.good]
        if request.awaiting == 'right':
            return request.revisions[request.bad]
        if request.awaiting == 'search' and request.bad - request.good > 1:
            return request.revisions[(request.good + request.bad) // 2]
        return None

    def launch(self, request, revision, now):
        index = request.revisions.index(revision)
        try:
            process = subprocess.Popen(
                [*request.command, revision], cwd=request.cwd,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                start_new_session=True, close_fds=True)
        except OSError:
            request.observations.append(Evidence(revision, 'launch error'))
            self.dispatch(request, revision, 'launch error')
            return
        probe = _Probe(request, revision, index, process, now, now + request.timeout)
        request.probe = probe
        self.probes.append(probe)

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

    def finish_cancelled(self, request):
        self.finish(request, 'cancelled', 'localization cancelled')

    def cleanup_owners(self, now):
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
        return bool(self.probes) or any(not req.terminal for req in self.requests.values())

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
        reply = self.broker.handle(message)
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
