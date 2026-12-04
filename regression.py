"""Find an adjacent pass/fail boundary using real process exit results."""
import subprocess
from dataclasses import dataclass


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
