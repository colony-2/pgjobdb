#!/usr/bin/env python3
"""Build a test helper against an authentic, published scheduler source."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def main(output, source_format):
    http_only = source_format == '17-http'
    if http_only:
        source_format = '17'
    path = 'github.com/colony-2/pgjobdb'
    ref, revision, checksum = {
        '14': ('794a8970e279c7b6fb8b64b4a3479c11aa428805', '794a8970e279c7b6fb8b64b4a3479c11aa428805', 'h1:g5a69uV2qn08Jc5CYfb7xtW7160hsVAjNOAHPROFVCE='),
        '15': ('621ed7f01f661268edd883b3fa48a62b148a782d', '621ed7f01f661268edd883b3fa48a62b148a782d', 'h1:V3sdBxN6D3+m4Wd//T+9Pf3WsXONNO/s53yVEnJJ8rU='),
        '16': ('v0.0.32', 'db2282c90d119dfdc77fc662703c36f750c937a3', 'h1:gC2mbHqItIcBtpr8xBrEYZAXg3v7U2COAhqJgMco3EM='),
        '17': ('v0.0.34', 'b0bf96bf39cd96bd64ecd2c479b20370671ba20f', 'h1:+v1dL43wwAhNFBEs/h6pgir6PpyIALP525L6z6mJvnc='),
        '18': ('v0.0.35-0.20261213001345-2fe57ac9c560', '2fe57ac9c56023f3e3b166c2f2ca9ea895d7f6c8', 'h1:uRUCQwM0Axpf8ai2bKxg4z4RnDE4d7wFXPd4j+lgpDM='),
    }[source_format]
    env = dict(os.environ, GOWORK='off', GOFLAGS='')
    module = json.loads(subprocess.check_output(['go', 'mod', 'download', '-json', path + '@' + ref], env=env, timeout=120))
    if module.get('Origin', {}).get('Hash') != revision or module['Sum'] != checksum:
        raise RuntimeError('unexpected historical module identity')
    modsum = {'17': 'h1:Ik97QqvMNBDDU/51dogr+NP0gYvIhxxPnSTIFKh6XOs=',
              '18': 'h1:5yqFQICAxFf7i1g4vQ6+FB+POz2ubMpyUviocFZbTs8='}.get(source_format)
    if modsum and module['GoModSum'] != modsum:
        raise RuntimeError(f'unexpected format-{source_format} go.mod identity')
    print(f"Historical fixture source: {path} {module['Version']} {revision} {module['Sum']}", flush=True)
    with tempfile.TemporaryDirectory() as scratch:
        source = Path(scratch) / 'source'
        shutil.copytree(module['Dir'], source)
        for item in source.rglob('*'):
            item.chmod(item.stat().st_mode | 0o200)
        package = './pkg/pgjobdb/runtime/integration' if http_only else './pkg/pgjobdb/installer'
        if not http_only:
            fixture = f'format{source_format}_fixture_test.go' if source_format in ('17', '18') else 'format14_fixture_test.go'
            shutil.copyfile(Path(__file__).with_name(fixture), source / 'pkg/pgjobdb/installer' / fixture)
            if source_format in ('17', '18'):
                fixture = 'supersession_frozen_fixture_test.go'
                shutil.copyfile(Path(__file__).with_name(fixture), source / 'pkg/pgjobdb/installer' / fixture)
        tags = ['-tags=integration'] if source_format in ('17', '18') else []
        subprocess.run(['go', 'test', '-mod=readonly', *tags, '-c', '-o', str(output), package], cwd=source, env=env, check=True)


if __name__ == '__main__':
    main(Path(sys.argv[1]).resolve(), sys.argv[2] if len(sys.argv) > 2 else '14')
