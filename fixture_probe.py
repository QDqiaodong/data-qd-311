"""Execute one synthetic release and check its rendered route."""
import json
import subprocess
import sys
from pathlib import Path


def main():
    root = Path(sys.argv[1])
    manifest = json.loads((root / 'revisions.json').read_text(encoding='utf-8'))
    revision = manifest[sys.argv[2]]
    result = subprocess.run([sys.executable, '-B', '-c', revision], capture_output=True, timeout=1)
    if result.returncode:
        return 125
    return int(result.stdout != b'/ready\n')


if __name__ == '__main__':
    raise SystemExit(main())
