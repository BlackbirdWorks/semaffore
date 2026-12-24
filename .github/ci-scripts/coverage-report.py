#!/usr/bin/env python3
"""Line coverage as Markdown: coverage-report.py <lcov file> [<lcov file of the run without the emulator tests>]

One row for each crate and the total, then every file under 90% with the lines no test ran. The test helpers have a
row of their own and are left out of the total and of the list of files. A report: it never fails for a low number.
"""

import re
import sys
from collections import defaultdict

FLOOR = 90
HELPERS = "semaffore-testhelpers"
SOURCE = re.compile(r"(?:^|/)(crates/([^/]+)/.+)$")


def read(path):
    """The hits of each line of each file under crates/: {file: {line: hits}}."""
    files = defaultdict(dict)
    lines = None
    with open(path, encoding="utf-8") as report:
        for record in report:
            tag, _, value = record.strip().partition(":")
            if tag == "SF":
                found = SOURCE.search(value)
                lines = files[found[1]] if found else None
            elif tag == "DA" and lines is not None:
                number, hits = (int(part) for part in value.split(",")[:2])
                lines[number] = max(hits, lines.get(number, 0))
    if not any(files.values()):
        sys.exit(f"{path}: no line of a file under crates/")
    return files


def crate_of(file):
    return file.split("/")[1]


def share(files, keep):
    """The number of lines and the covered percentage of the files that `keep` takes; None when they have no line."""
    hits = [count for file, lines in files.items() if keep(file) for count in lines.values()]
    return (len(hits), 100 * sum(count > 0 for count in hits) / len(hits)) if hits else None


def uncovered(lines):
    """The lines with no hit, as ranges: lines without code between two of them do not end a range."""
    ranges, start, last = [], None, None
    for number in sorted(lines):
        if lines[number] == 0:
            start, last = start or number, number
        elif start:
            ranges.append((start, last))
            start = None
    if start:
        ranges.append((start, last))
    return ", ".join(str(a) if a == b else f"{a}-{b}" for a, b in ranges)


def percent(found):
    # cut, not rounded: a file listed as under 90% never reads 90.0%
    return f"{int(found[1] * 10) / 10:.1f}%" if found else "-"


def main(paths):
    full = read(paths[0])
    plain = read(paths[1]) if len(paths) > 1 else None

    def row(name, keep):
        cells = [name, str(share(full, keep)[0]), percent(share(full, keep))]
        if plain is not None:
            cells.append(percent(share(plain, keep)))
        print(f"| {' | '.join(cells)} |")

    print("### Line coverage\n")
    print("| Crate | Lines | Covered |" + (" Without the emulator tests |" if plain is not None else ""))
    print("|---|---|---|" + ("---|" if plain is not None else ""))
    for crate in sorted({crate_of(file) for file, lines in full.items() if lines}):
        note = " (not in the total)" if crate == HELPERS else ""
        row(crate + note, lambda file, crate=crate: crate_of(file) == crate)
    row("**total**", lambda file: crate_of(file) != HELPERS)

    print(f"\n### Files under {FLOOR}%\n")
    low = []
    for file, lines in full.items():
        found = share({file: lines}, lambda _: True)
        if found and found[1] < FLOOR and crate_of(file) != HELPERS:
            low.append((found[1], file, found))
    if not low:
        print("None.")
        return
    print("| File | Lines | Covered | Uncovered lines |")
    print("|---|---|---|---|")
    for _, file, found in sorted(low):
        print(f"| `{file}` | {found[0]} | {percent(found)} | {uncovered(full[file])} |")


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    main(sys.argv[1:])
