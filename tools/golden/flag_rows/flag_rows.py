#!/usr/bin/env python3
"""Flag files read by a built Go relay of semaphore: what it serves of each, and what its log says of a refused one.

usage: flag_rows.py <go-relay-binary> <work-dir> <fixtures-dir> <rows-out-dir>

The recorded files of `<fixtures-dir>` (`crates/semaffore-config/tests/fixtures`) give the cases, and the answers are
written again into `<rows-out-dir>`: `flag_file_rows.jsonl`, `variation_rows.jsonl` and `flag_file_faults.jsonl`. A new
case is a new row with any answer. Each file is the only flag file of a keyed flag set of its own.
"""
import json, os, re, secrets, shutil, signal, socket, subprocess, sys, time, urllib.error

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "flag_matrix"))
from flag_matrix import open_url  # noqa: E402
import urllib.request  # noqa: E402

VARIATION = "f:\n  variations:\n    a: %s\n  defaultRule:\n    variation: a\n"
SENTINEL = "zz_last:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
# file name, the text of the flag file of a row
FILES = {
    "flag_file_rows.jsonl": lambda row: row["yaml"],
    "variation_rows.jsonl": lambda row: VARIATION % row["yaml"],
    "flag_file_faults.jsonl": lambda row: row["input"],
}


# the keys of the flag sets of one run; no recorded row holds one
RUN = secrets.token_hex(16)


def key(i):
    return f"{RUN}-{i}"


def serve(relay, work, texts):
    """For each text: the flags the relay serves (None: the set is not served); and why a set file is invalid."""
    shutil.rmtree(work, ignore_errors=True)
    files = os.path.join(work, "files")
    os.makedirs(files + "/flagsets")
    for i, text in enumerate(texts + [SENTINEL]):
        with open(f"{files}/f{i}.yaml", "w", encoding="utf-8", newline="") as f:
            f.write(text)
        with open(f"{files}/flagsets/s{i}.yaml", "w") as f:
            f.write(f"name: s{i}\napiKeys: [{key(i)}]\nflags:\n  - key: f{i}.yaml\n")
    with socket.socket() as s, socket.socket() as t:
        s.bind(("127.0.0.1", 0))
        t.bind(("127.0.0.1", 0))
        port, ops = s.getsockname()[1], t.getsockname()[1]
    with open(work + "/bootstrap.yaml", "w") as f:
        f.write(
            "version: 2\nconnections:\n  control: {type: file, path: %s}\nflagSets:\n  jitter: 0\n  sources:\n"
            "    - {connection: control, prefix: flagsets/}\nserver:\n  listeners:\n    - {name: api, address: \"127.0.0.1:%d\"}\n"
            "    - {name: ops, address: \"127.0.0.1:%d\", role: ops}\n"
            % (files, port, ops)
        )

    def ask(i):
        request = urllib.request.Request(
            f"http://127.0.0.1:{port}/ofrep/v1/evaluate/flags", data=b'{"context":{"targetingKey":"u"}}', method="POST"
        )
        request.add_header("Content-Type", "application/json")
        request.add_header("X-API-Key", key(i))
        try:
            # `-0` is how the relay writes the float -0.0, which an int would lose
            return json.load(open_url(request, 60), parse_int=lambda text: -0.0 if text == "-0" else int(text))["flags"]
        except urllib.error.HTTPError:
            return None

    with open(work + "/relay.log", "w") as log:
        proc = subprocess.Popen([relay, "--config", work + "/bootstrap.yaml"], stdout=log, stderr=log)
        try:
            # one pass publishes all sets at once: the last one answers when every file has been read
            end = time.monotonic() + 240
            while True:
                try:
                    if ask(len(texts)) is not None:
                        break
                except OSError:
                    pass
                if proc.poll() is not None or time.monotonic() > end:
                    sys.exit("flag_rows: the relay did not serve; see " + work + "/relay.log")
                time.sleep(0.1)
            served = [ask(i) for i in range(len(texts))]
            info = json.load(open_url(f"http://127.0.0.1:{ops}/info", 60))
        finally:
            proc.send_signal(signal.SIGTERM)
            proc.wait(30)
    invalid = info["config"]["flagSources"].get("invalid") or []
    return served, {entry["file"]: entry["reason"] for entry in invalid}


def fault(reason, i):
    """The reason of the refused set `s<i>`, in the form of `flag_file_faults.jsonl`."""
    if reason is None:
        return None
    reason = reason.removeprefix(f"flags control/f{i}.yaml: ")
    found = re.search(r'first problem: invalid-value, in flags "([^"]*)"', reason)
    if found:
        return "invalid-value:" + found.group(1)
    return reason.removeprefix("the object is not a valid document: ")


def main(relay, work, fixtures, out):
    os.makedirs(out, exist_ok=True)
    for name, text in FILES.items():
        with open(os.path.join(fixtures, name), encoding="utf-8") as f:
            lines = [line for line in f.read().split("\n") if line]
        rows = [json.loads(line) for line in lines]
        # `/info` lists at most 20 refused sets, so the rows about reasons run 20 to a relay
        size = 20 if name == "flag_file_faults.jsonl" else len(rows)
        answered = []
        for start in range(0, len(rows), size):
            batch = [text(row) for row in rows[start : start + size]]
            served, invalid = serve(relay, os.path.join(work, name), batch)
            answered += [(flags, invalid.get(f"control/flagsets/s{i}.yaml"), i) for i, flags in enumerate(served)]
        for row, (flags, reason, i) in zip(rows, answered):
            if name == "flag_file_faults.jsonl":
                row["go"] = fault(reason, i) if flags is None else "served"
            elif flags is None:
                row["want"] = "refuse"
            elif name == "variation_rows.jsonl":
                row["want"] = {"value": next(f["value"] for f in flags if f["key"] == "f")}
            else:
                row["want"] = {"flags": {f["key"]: f["value"] for f in flags if "value" in f}}
        with open(os.path.join(out, name), "w", encoding="utf-8") as f:
            # a row with the same answer keeps its bytes, so that only a real difference shows
            for line, row in zip(lines, rows):
                same = json.dumps(json.loads(line), sort_keys=True) == json.dumps(row, sort_keys=True)
                f.write((line if same else json.dumps(row)) + "\n")


if __name__ == "__main__":
    main(*sys.argv[1:5])
