#!/usr/bin/env python3 -I
"""Field by form matrix of flag files, run through the Go relay.

usage: flag_matrix.py <go-relay-binary> <work-dir> <rows-out.jsonl> [port]

Builds one flag file for each field of the flag model and each way a YAML value can be written, serves each from its own
flag set (keyed) to the Go relay, and writes one row for each file: its text `y`, the slot `s`, whether the relay served
it `ok`, and, when served, the answers `a` of the bulk route for two contexts (the second one makes the rules of the
files match). The flag key of each file is made unique (`c<n>_f`) for the relay and written as `f` in the row. The relay is stopped by its pid. Copy the output to
`crates/semaffore-eval/tests/golden/flag_matrix_rows.jsonl`.
"""
import json, os, shutil, signal, subprocess, sys, time, urllib.error, urllib.parse, urllib.request


class Number(str):
    """A JSON number kept as the text the relay wrote (`-0` and `1e21` stay as they are)."""


def read_json(raw):
    return json.loads(raw, parse_int=Number, parse_float=Number)


def write_json(value):
    if isinstance(value, Number):
        return str(value)
    if isinstance(value, dict):
        return "{" + ", ".join(f"{json.dumps(k)}: {write_json(v)}" for k, v in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ", ".join(write_json(v) for v in value) + "]"
    return json.dumps(value)


ANC = "zz: {s: &s abc, i: &i 5, m: &m {a: 1}, l: &l [1], n: &n ~}"
RULE = "query: 'k eq \"x\"'"
D1, D2 = "2030-01-01T00:00:00Z", "2031-01-01T00:00:00Z"
# each slot: template with {V}; whole file built around it
def flag(body):  # body lines indented at flag level
    return "@f:\n  " + ANC + "\n" + body
def base(**over):
    f = {"variations": "{a: 1, b: 2}", "defaultRule": "{variation: a}"}
    f.update(over)
    return flag("".join(f"  {k}: {v}\n" for k, v in f.items()))
S = {}
# flag level
for k in ["version", "disable", "trackEvents", "bucketingKey", "converter", "metadata", "variations", "targeting", "defaultRule", "scheduledRollout", "experimentation", "spanAttributes"]:
    S["flag." + k] = lambda V, k=k: base(**{k: V})
S["flag.variations.a"] = lambda V: base(variations="{a: %s, b: 2}" % V)
S["flag.metadata.m"] = lambda V: base(metadata="{m: %s}" % V)
S["flag.experimentation.start"] = lambda V: base(experimentation="{start: %s, end: %s}" % (V, D2))
S["flag.experimentation.end"] = lambda V: base(experimentation="{start: %s, end: %s}" % (D1, V))
S["flag.spanAttributes.requestHeaders"] = lambda V: base(spanAttributes="{requestHeaders: %s}" % V)
S["flag.spanAttributes.flagMetadata"] = lambda V: base(spanAttributes="{flagMetadata: %s}" % V)
S["flag.targeting[0]"] = lambda V: base(targeting="[%s]" % V)
def rule(**r):
    r = dict(r); return "{" + ", ".join(f"{k}: {v}" for k, v in r.items()) + "}"
for k in ["name", "query", "variation", "percentage", "progressiveRollout", "disable", "onError"]:
    S["rule." + k] = lambda V, k=k: base(targeting="[" + rule(**{"query": "'k eq \"x\"'", "variation": "b", k: V}) + "]")
    S["default." + k] = lambda V, k=k: base(defaultRule=rule(**{"variation": "a", k: V}))
S["rule.percentage.a"] = lambda V: base(targeting="[" + rule(query="'k eq \"x\"'", percentage="{a: %s, b: 50}" % V) + "]")
S["rule.percentage.b"] = lambda V: base(targeting="[" + rule(query="'k eq \"x\"'", percentage="{a: 50, b: %s}" % V) + "]")
S["default.percentage.a"] = lambda V: base(defaultRule=rule(percentage="{a: %s, b: 50}" % V))
S["rule.queryAndName"] = lambda V: base(targeting="[" + rule(name=V, query=V, variation="b") + "]")
def prog(i, e): return "{initial: %s, end: %s}" % (i, e)
PI = "{variation: a, percentage: 0, date: %s}" % D1
PE = "{variation: b, percentage: 100, date: %s}" % D2
for part, mk in [("initial", lambda s: prog(s, PE)), ("end", lambda s: prog(PI, s))]:
    S[f"prog.{part}"] = lambda V, mk=mk: base(targeting="[" + rule(query="'k eq \"x\"'", progressiveRollout=mk(V)) + "]")
    for k, good in [("variation", "b"), ("percentage", "50"), ("date", D1)]:
        def f(V, mk=mk, k=k, part=part):
            d = {"variation": "a" if part == "initial" else "b", "percentage": "0" if part == "initial" else "100", "date": D1 if part == "initial" else D2}
            d[k] = V
            return base(targeting="[" + rule(query="'k eq \"x\"'", progressiveRollout=mk("{" + ", ".join(f"{a}: {b}" for a, b in d.items()) + "}")) + "]")
        S[f"prog.{part}.{k}"] = f
prog_end = None
def sched(**s):
    s = {"date": D1, **s}; return "[{" + ", ".join(f"{k}: {v}" for k, v in s.items()) + "}]"
S["sched[0]"] = lambda V: base(scheduledRollout="[%s]" % V)
for k in ["date", "disable", "trackEvents", "version", "bucketingKey", "metadata", "variations", "targeting", "defaultRule", "experimentation"]:
    S["sched." + k] = lambda V, k=k: base(scheduledRollout=sched(**{k: V}))
S["sched.variations.a"] = lambda V: base(scheduledRollout=sched(variations="{a: %s}" % V))
S["sched.metadata.m"] = lambda V: base(scheduledRollout=sched(metadata="{m: %s}" % V))
S["sched.targeting[0]"] = lambda V: base(scheduledRollout=sched(targeting="[%s]" % V))
S["sched.targeting[0].variation"] = lambda V: base(scheduledRollout=sched(targeting="[" + rule(query="'k eq \"x\"'", variation=V) + "]"))
S["sched.targeting[0].percentage.a"] = lambda V: base(scheduledRollout=sched(targeting="[" + rule(query="'k eq \"x\"'", percentage="{a: %s, b: 50}" % V) + "]"))
S["sched.defaultRule.variation"] = lambda V: base(scheduledRollout=sched(defaultRule=rule(variation=V)))
S["sched.experimentation.start"] = lambda V: base(scheduledRollout=sched(experimentation="{start: %s, end: %s}" % (V, D2)))
S["top.flagvalue"] = lambda V: "@f: " + V + "\n"
FORMS = ["a", "!!str a", "\"a\"", "abc", "'abc'", '"abc"', "!!str 5", "!!int 5", "!!int abc", "!!float 1.5", "!!bool true", "!!bool yes", '!!null ""', "!!binary aGk=", "!!timestamp 2030-01-01",
 "yes", "on", "y", "true", "5", "0o17", "017", "1_000", "+1", ".inf", ".nan", "~", "", "1:30", "2030-01-01", "+18446744073709551615", "{a: 1}", "{a: ~}", "[1]", "[~]", "[]", "*s", "*i", "*m", "*n"]
cases = []
for name, fn in S.items():
    for v in FORMS:
        cases.append({"slot": name, "form": v, "yaml": fn(v)})


CONTEXTS = [{"targetingKey": "u"}, {"targetingKey": "u", "k": "x"}]


def open_url(target, timeout):
    """urlopen for http and https only; `target` is a URL or a Request."""
    url = target.full_url if isinstance(target, urllib.request.Request) else target
    scheme = urllib.parse.urlsplit(url).scheme
    if scheme not in ("http", "https"):
        raise ValueError(f"refused URL scheme {scheme!r} in {url!r}: only http and https are allowed")
    return urllib.request.urlopen(target, timeout=timeout)  # nosec B310  # scheme checked above


def run(relay, work, out, port):
    files = os.path.join(work, "files")
    shutil.rmtree(files, ignore_errors=True)
    os.makedirs(files + "/flagsets")
    for i, c in enumerate(cases):
        c["text"] = c["yaml"].replace("@", f"c{i}_")
        with open(f"{files}/f{i}.yaml", "w", newline="") as f:
            f.write(c["text"])
        with open(f"{files}/flagsets/s{i}.yaml", "w") as f:
            f.write(f"name: s{i}\napiKeys: [key-{i}-abcdefgh]\nflags:\n  - key: f{i}.yaml\n")
    cfg = os.path.join(work, "bootstrap.yaml")
    with open(cfg, "w") as f:
        f.write(
            "version: 2\nconnections:\n  control: {type: file, path: %s}\nflagSets:\n  jitter: 0\n  sources:\n"
            "    - {connection: control, prefix: flagsets/}\nserver:\n  listeners:\n    - {name: api, address: \"127.0.0.1:%s\"}\n"
            % (files, port)
        )
    log = open(os.path.join(work, "relay.log"), "w")
    proc = subprocess.Popen([relay, "--config", cfg], stdout=log, stderr=log)
    try:
        for _ in range(100):
            time.sleep(0.2)
            try:
                open_url(f"http://127.0.0.1:{port}/readyz", 10)
                break
            except urllib.error.HTTPError:
                break
            except OSError:
                pass
        time.sleep(8)

        def get(i, ctx):
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/ofrep/v1/evaluate/flags", data=json.dumps({"context": ctx}).encode(), method="POST"
            )
            req.add_header("Content-Type", "application/json")
            req.add_header("X-API-Key", f"key-{i}-abcdefgh")
            try:
                r = open_url(req, 30)
                return r.status, read_json(r.read())
            except urllib.error.HTTPError as e:
                return e.code, None

        with open(out, "w") as rows:
            for i, c in enumerate(cases):
                answers = []
                for ctx in CONTEXTS:
                    status, body = get(i, ctx)
                    if status != 200:
                        answers = None
                        break
                    answers.append(
                        [
                            {k: v for k, v in item.items() if k != "key"}
                            for item in sorted(body["flags"], key=lambda item: item["key"])
                        ]
                    )
                rows.write(write_json({"s": c["slot"], "y": c["yaml"].replace("@", ""), "ok": answers is not None, "a": answers}) + "\n")
    finally:
        proc.send_signal(signal.SIGTERM)
        proc.wait(10)


if __name__ == "__main__":
    run(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4] if len(sys.argv) > 4 else "18090")
