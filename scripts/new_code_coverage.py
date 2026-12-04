#!/usr/bin/env python3
"""Coverage of the code a pull request adds: fails below 80% and lists each file.

Reads Go cover profiles and/or a coverage.py JSON report, plus the lines added since --base (git diff).
Only lines the coverage tools count as code are measured, and tests aren't in the reports. In GitHub
Actions the table also goes to the job summary. To check a branch before pushing:

    mkdir -p tmp/coverage
    go test -coverpkg=./internal/... -coverprofile=tmp/coverage/go.out ./...
    (cd simulator && python3 -m coverage run --source=fleet_sim -m unittest && python3 -m coverage json -o ../tmp/coverage/py.json)
    python3 scripts/new_code_coverage.py --go tmp/coverage/go.out --py tmp/coverage/py.json --py-root simulator --base origin/develop
"""
import argparse
import json
import math
import os
import re
import subprocess
import sys
from pathlib import Path

MIN = 80
HUNK = re.compile(r'@@ -\S+ \+(\d+)(?:,(\d+))? @@')
BLOCK = re.compile(r'(.+):(\d+)\.\d+,(\d+)\.\d+ (\d+) (\d+)')


def parse_diff(diff):
    """{path: line numbers added or changed} from `git diff -U0`."""
    added, path = {}, None
    for line in diff.splitlines():
        if line.startswith('+++ '):
            path = line[6:] if line.startswith('+++ b/') else None
        elif path and (m := HUNK.match(line)):
            start, count = int(m[1]), int(m[2] or 1)
            added.setdefault(path, set()).update(range(start, start + count))
    return added


def go_lines(profile, module):
    """{path: (code lines, covered lines)} from a Go cover profile."""
    files = {}
    for m in map(BLOCK.fullmatch, profile.splitlines()):
        if m and m[4] != '0':
            code, hit = files.setdefault(m[1].removeprefix(module + '/'), (set(), set()))
            lines = range(int(m[2]), int(m[3]) + 1)
            code.update(lines)
            if m[5] != '0':
                hit.update(lines)
    return files


def py_lines(report, root):
    """{path: (code lines, covered lines)} from a coverage.py JSON report made in root."""
    files = {}
    for path, f in report['files'].items():
        hit = set(f['executed_lines'])
        files[Path(root, path).as_posix()] = (hit | set(f['missing_lines']), hit)
    return files


def percent(hit, total):
    # Rounded down, so 79.9% shows as 79% and fails, never as a passing-looking 80%.
    return math.floor(100 * hit / total) if total else 100


def band(pct):
    return '☀️' if pct >= 90 else '👍' if pct >= MIN else '👎'


def report(files, added):
    """Markdown summary, and whether the new code meets MIN."""
    rows, total, hit = [], 0, 0
    for path, (code, covered) in sorted(files.items()):
        new = added.get(path, set()) & code
        if new:
            n = len(new & covered)
            total, hit = total + len(new), hit + n
            p, whole = percent(n, len(new)), percent(len(code & covered), len(code))
            rows.append(f'| {band(p)} | `{path}` | {p}% ({n}/{len(new)} lines) | {whole}% |')
    p = percent(hit, total)
    head = f'{band(p)} {p}% ({hit}/{total} lines)' if total else 'no new code to measure'
    every = [f'| {band(w)} | `{path}` | {w}% |' for path, (code, covered) in sorted(files.items())
             for w in [percent(len(code & covered), len(code))]]
    text = [f'## Coverage of new code: {head}', '',
            f'New code needs at least {MIN}%: ☀️ 90% or more, 👍 {MIN}–89%, 👎 below {MIN}%.', '']
    if rows:
        text += ['| | File | New code | Whole file |', '|---|---|---|---|', *rows, '']
    text += ['<details><summary>Every measured file</summary>', '',
             '| | File | Coverage |', '|---|---|---|', *every, '', '</details>', '']
    return '\n'.join(text), p >= MIN


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--go', type=Path, action='append', default=[],
                    help='Go cover profile; repeat it to combine runs (unit tests, end-to-end)')
    ap.add_argument('--py', type=Path, help='coverage.py JSON report (coverage json)')
    ap.add_argument('--py-root', default='.', help='directory coverage.py ran in')
    ap.add_argument('--base', default='HEAD^1',
                    help="commit to compare with; the default is the target branch in a pull request's merge commit")
    args = ap.parse_args()

    files = {}
    if args.go:
        module = re.search(r'^module\s+(\S+)', Path('go.mod').read_text(), re.M)[1]
        files |= go_lines('\n'.join(p.read_text() for p in args.go), module)
    if args.py:
        files |= py_lines(json.loads(args.py.read_text()), args.py_root)
    diff = subprocess.run(['git', '-c', 'core.quotePath=false', 'diff', '-U0', '--no-color', args.base, 'HEAD'],
                          capture_output=True, text=True, encoding='utf-8', check=True).stdout
    text, ok = report(files, parse_diff(diff))
    print(text)
    if summary := os.environ.get('GITHUB_STEP_SUMMARY'):
        with open(summary, 'a', encoding='utf-8') as f:
            f.write(text)
    if not ok:
        print(f'::error::New code is under {MIN}% covered. Add tests for the files marked 👎 above.')
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
