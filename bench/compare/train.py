#!/usr/bin/env python3
"""The fixed training workload of the PGO build: `train.py RUN RELAY_BINARY LOADGEN_BINARY`.

It reuses the data and containers of `compare.py` (100 keyed flag sets, segment members in Valkey), adds one public
flag set, starts the relay as a child process, sends the request counts of `MIX`, checks that every answer has the
expected status, and stops the relay with SIGTERM so that the profile is written. Counts, not durations: the same mix
gives the same profile on a slow and a fast machine. Needs docker and the aws CLI.
"""
import collections
import json
import os
import signal
import subprocess
import sys
import time

import compare

CONCURRENCY = "32"
LIMIT_S = "300"  # upper bound of one row, far above what it needs
PUBLIC_FLAGS = 4
ONE = "/flags/"
BULK = "/flags"
# name, path below /ofrep/v1/evaluate, keys, context rows, send If-None-Match, requests, expected status
MIX = [
    ("single plain", ONE + "flag-00", "keyed", "plain", False, 20000, 200),
    ("single targeting", ONE + "flag-16", "keyed", "plain", False, 20000, 200),
    ("single percentage", ONE + "flag-18", "keyed", "plain", False, 10000, 200),
    ("single Valkey segment", ONE + "flag-19", "keyed", "segment", False, 20000, 200),
    ("bulk with a Valkey segment", BULK, "keyed", "segment", False, 5000, 200),
    ("bulk If-None-Match hit", BULK, "keyed", "segment", True, 5000, 304),
    ("public single", ONE + "public-00", "none", "plain", False, 5000, 200),
    ("public bulk, no segments", BULK, "none", "plain", False, 2000, 200),
    ("wrong key", ONE + "flag-00", "wrong", "plain", False, 1000, 401),
    ("unknown flag", ONE + "nope", "keyed", "plain", False, 1000, 404),
]


def add_public_set(run):
    with open(compare.p(run, "data/sets", "public.yaml"), "w") as f:
        f.write("public: true\nflags:\n  - key: flags/public.yaml\n")
    with open(compare.p(run, "data/flags", "public.yaml"), "w") as f:
        for i in range(PUBLIC_FLAGS):
            f.write(f"public-{i:02d}:\n  variations: {{enabled: true, disabled: false}}\n"
                    "  defaultRule: {name: default, variation: enabled}\n")


def write_plan(run, keys, which, rows, with_etag):
    path = compare.p(run, "plan.jsonl")
    # 200 entity tags are enough to train the 304 path; otherwise every context is used once
    with open(path, "w") as f:
        for i in range(200 if with_etag else len(rows)):
            key = {"keyed": keys[i % len(keys)], "none": "", "wrong": "no-such-key"}[which]
            item = {"key": key, "body": json.dumps(rows[i % len(rows)])}
            if with_etag:
                item["etag"] = compare.http("POST", "/ofrep/v1/evaluate/flags", key, rows[i % len(rows)])[1]["etag"]
            f.write(json.dumps(item) + "\n")
    return path


def wait_ready(relay):
    end = time.monotonic() + 120
    while time.monotonic() < end and relay.poll() is None:
        try:
            if compare.open_url(f"http://{compare.API}/readyz", 1).status == 200:
                return
        except OSError:
            time.sleep(0.1)
    sys.exit("the relay did not get ready")


def drive(run, loadgen):
    with open(compare.p(run, "keys.txt")) as f:
        keys = f.read().split()
    contexts = {}
    for kind in ("plain", "segment"):
        with open(compare.p(run, f"body-{kind}.jsonl")) as f:
            contexts[kind] = [json.loads(line) for line in f]
    for label, path, which, rows, with_etag, count, status in MIX:
        plan = write_plan(run, keys, which, contexts[rows], with_etag)
        out = json.loads(compare.sh([loadgen, f"http://{compare.API}/ofrep/v1/evaluate{path}", plan,
                                     CONCURRENCY, "0", LIMIT_S, str(count)]).stdout)
        if out["codes"] != {str(status): count}:
            sys.exit(f"{label}: want {count} answers {status}, got {out['codes']}")
        print(f"{label}: {count} x {status}, {out['rps']:.0f} req/s, p50 {out['p50_ms']:.2f} ms, "
              f"p99 {out['p99_ms']:.2f} ms", flush=True)


def tail_log(path):
    with open(path, errors="replace") as f:
        lines = collections.deque(f, 50)
    sys.stderr.write("--- last lines of relay.log ---\n" + "".join(lines))


def main(run, binary, loadgen):
    compare.gen(run)
    add_public_set(run)
    try:
        compare.up(run)
        cfg = os.path.abspath(compare.p(run, "cfg"))
        os.makedirs(cfg, exist_ok=True)
        with open(compare.p(run, "cred")) as src, open(compare.p(cfg, "cred"), "w") as dst:
            dst.write(src.read())
        with open(compare.p(run, "bootstrap.tmpl.yaml")) as f:
            boot = f.read().replace("ENDPOINT", compare.load_state(run)["endpoint"]).replace("/cfg/", cfg + "/")
        with open(compare.p(cfg, "bootstrap.yaml"), "w") as f:
            f.write(boot)
        env = dict(os.environ, SEMAPHORE_CONFIG=compare.p(cfg, "bootstrap.yaml"))
        with open(compare.p(run, "relay.log"), "w") as log:
            relay = subprocess.Popen([os.path.abspath(binary)], env=env, stdout=log, stderr=log)
            trained = False
            try:
                wait_ready(relay)
                drive(run, loadgen)
                # a relay that does not end with 0 has not written its profile
                relay.send_signal(signal.SIGTERM)
                if relay.wait(timeout=90) != 0:
                    sys.exit(f"the relay ended with {relay.returncode}")
                trained = True
            finally:
                if relay.poll() is None:
                    relay.kill()
                    relay.wait()
                if not trained:
                    # the work directory is removed afterwards: without this the cause is lost
                    tail_log(log.name)
    finally:
        compare.down(run)


if __name__ == "__main__":
    main(*sys.argv[1:])
