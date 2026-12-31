#!/usr/bin/env python3
"""Checks `tools/golden/manifest.txt` against the tree.

usage: manifest.py [--compared <file>]

Every tracked file under `crates/*/tests` or `crates/semaffore-testhelpers/fixtures/golden` that is no Rust source
matches exactly one line of the manifest, and every line matches a file. A line is `recorded <pattern> <recorder>` for what a tool of this directory records from semaphore,
or `hand <pattern> <reason>` for what is written by hand. With `--compared` (the paths that `drift.sh` compared) the
recorded files and the compared ones must be the same, so that a recorder cannot be named and left out of the drift check.
"""
import os, re, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))


def pattern(glob):
    """`*` matches within a folder, `**` across folders."""
    parts = re.split(r"(\*\*|\*)", glob)
    return re.compile("".join({"**": ".*", "*": "[^/]*"}.get(p, re.escape(p)) for p in parts) + r"\Z")


def entries():
    with open(os.path.join(HERE, "manifest.txt"), encoding="utf-8") as f:
        for number, line in enumerate(f, 1):
            if not line.strip() or line.startswith("#"):
                continue
            fields = line.split(None, 2)
            if len(fields) != 3 or fields[0] not in ("recorded", "hand"):
                sys.exit(f"::error::manifest.txt:{number}: want `recorded|hand <pattern> <recorder or reason>`")
            yield number, fields[0], fields[1], fields[2].strip()


def main(args):
    listed = subprocess.run(["git", "-C", ROOT, "ls-files", "-z", "--", "crates/*/tests/**",
                             "crates/semaffore-testhelpers/fixtures/golden/**"],
                            check=True, capture_output=True, text=True).stdout.split("\0")
    files = [name for name in listed if name and not name.endswith(".rs")]
    problems, matched, recorded, used = [], {}, set(), set()
    for number, kind, glob, note in entries():
        if kind == "recorded" and not os.path.isfile(os.path.join(HERE, note.split()[0])):
            problems.append(f"manifest.txt:{number}: there is no recorder tools/golden/{note.split()[0]}")
        for name in filter(pattern(glob).match, files):
            used.add(number)
            matched.setdefault(name, []).append(number)
            if kind == "recorded":
                recorded.add(name)
        if number not in used:
            problems.append(f"manifest.txt:{number}: {glob} matches no file")
    for name in files:
        lines = matched.get(name, [])
        if not lines:
            problems.append(f"{name} is not in tools/golden/manifest.txt: name its recorder, or say why it has none")
        elif len(lines) > 1:
            problems.append(f"{name} matches the lines {lines} of manifest.txt")
    if args[:1] == ["--compared"]:
        with open(args[1], encoding="utf-8") as f:
            compared = set(f.read().split("\n")) - {""}
        # a gap between the two is a recorder that is named and not run, or the other way round
        compared = {os.path.relpath(os.path.join(ROOT, name), ROOT) for name in compared}
        problems += [f"{name} is marked recorded and drift.sh did not compare it" for name in sorted(recorded - compared)]
        problems += [f"drift.sh compared {name}, which is not marked recorded" for name in sorted(compared - recorded)]
    for problem in problems:
        print(f"::error::{problem}", file=sys.stderr)
    print(f"manifest: {len(recorded)} recorded files, {len(files) - len(recorded)} others, {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
