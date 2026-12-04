import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from regression import Inconclusive, locate


REVISIONS = tuple(f'r{i}' for i in range(1, 9))


def probe(root, broken=False):
    manifest = {rev: 'print("/ready")' if index < 4 else 'print("/legacy")'
                for index, rev in enumerate(REVISIONS)}
    if broken:
        manifest['r4'] = 'raise SystemExit(2)'
    (root / 'revisions.json').write_text(json.dumps(manifest), encoding='utf-8')
    return sys.executable, '-B', str(Path(__file__).with_name('fixture_probe.py')), str(root)


def exercise(root):
    result = locate(REVISIONS, probe(root))
    try:
        locate(REVISIONS, probe(root, broken=True))
    except Inconclusive as error:
        return result, error.observations[-1]
    raise AssertionError('unavailable revision was classified')


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        result, failed = exercise(Path(temp))
        assert (result.last_good, result.first_bad, failed.revision, failed.result) == ('r4', 'r5', 'r4', 'exit 125')
        print(f'last_good=r4 first_bad=r5 probes={len(result.observations)} unavailable=r4:inconclusive')
