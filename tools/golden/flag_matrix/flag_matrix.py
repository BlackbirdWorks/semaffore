#!/usr/bin/env python3 -I
"""Field by form matrix of flag files, run through the Go relay.

usage: flag_matrix.py <go-relay-binary> <work-dir> <rows-out.jsonl> [port]

Builds one flag file for each field of the flag model and each way a YAML value can be written, serves each from its own
flag set (keyed) to the Go relay, and writes one row for each file: its text `y`, the slot `s`, whether the relay served
it `ok`, and, when served, the answers `a` of the bulk route for two contexts (the second one makes the rules of the
files match). The flag key of each file is made unique (`c<n>_f`) for the relay and written as `f` in the row. The relay is stopped by its pid. Copy the output to
`crates/semaffore-eval/tests/golden/flag_matrix_rows.jsonl`.
"""
import json, os, secrets, shutil, signal, socket, subprocess, sys, time, urllib.error, urllib.parse, urllib.request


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

# flag files that are one JSON value: the Go relay reads such a text with its JSON reader and then with its YAML one
JSON_VALUES = {
    "plain string": "\"abc\"",
    "raw del": "\"a\x7fb\"",
    "raw c1 80": "\"a\u0080b\"",
    "raw c1 9f": "\"a\u009fb\"",
    "raw nel": "\"a\u0085b\"",
    "raw nbsp": "\"a\u00a0b\"",
    "raw ls": "\"a\u2028b\"",
    "raw ps": "\"a\u2029b\"",
    "raw bom": "\"a\ufeffb\"",
    "raw fffe": "\"a\ufffeb\"",
    "raw ffff": "\"a\uffffb\"",
    "raw astral": "\"a\U0001f600b\"",
    "escape nul": "\"a\\u0000b\"",
    "escape del": "\"a\\u007fb\"",
    "escape c1": "\"a\\u0080b\"",
    "escape pair": "\"a\\ud83d\\ude00b\"",
    "escape lone high": "\"a\\ud800b\"",
    "escape lone low": "\"a\\udc00b\"",
    "escape swapped": "\"a\\udc00\\ud800b\"",
    "escape fffe": "\"a\\ufffeb\"",
    "escape slash": "\"a\\/b\"",
    "escape bad x": "\"a\\x41b\"",
    "escape nel": "\"a\\u0085b\"",
    "escape ls": "\"a\\u2028b\"",
    "raw tab in string": "\"a\tb\"",
    "raw newline in string": "\"a\nb\"",
    "number 1": "1",
    "number 1.0": "1.0",
    "number -0": "-0",
    "number -0.0": "-0.0",
    "number 1e3": "1e3",
    "number 1E+3": "1E+3",
    "number 1.5e-3": "1.5e-3",
    "number 0.1": "0.1",
    "number 100000000000000000000": "100000000000000000000",
    "number 9223372036854775807": "9223372036854775807",
    "number 9223372036854775808": "9223372036854775808",
    "number 18446744073709551615": "18446744073709551615",
    "number 18446744073709551616": "18446744073709551616",
    "number -9223372036854775809": "-9223372036854775809",
    "number 1e21": "1e21",
    "number 1e308": "1e308",
    "number 1e999": "1e999",
    "number -1e999": "-1e999",
    "number 1e-999": "1e-999",
    "number 01": "01",
    "number +1": "+1",
    "number .5": ".5",
    "number 1.": "1.",
    "number 0x10": "0x10",
    "number NaN": "NaN",
    "number Infinity": "Infinity",
    "dup keys": "{\"k\":1,\"k\":2}",
    "dup keys nested": "{\"k\":{\"a\":1,\"a\":2}}",
    "trailing comma": "[1,]",
    "comment": "[1 /* c */]",
    "single quoted": "'a'",
    "true": "true",
    "null": "null",
    "merge key": "{\"<<\":{\"a\":1},\"b\":2}",
    "date text": "\"2024-01-01\"",
    "deep 250": "[" * 250 + "]" * 250,
}
JSON_FLAG = '{"@f":{"variations":{"a":%s},"defaultRule":{"variation":"a"}}}'
FIELDS = '"@f":{"variations":{"a":1},"defaultRule":{"variation":"a"}}'
JSON_FILES = {name: JSON_FLAG % value for name, value in JSON_VALUES.items()}
JSON_FILES |= {
    "leading bom": "\ufeff{" + FIELDS + "}",
    "leading del": "\x7f{" + FIELDS + "}",
    "trailing data": "{" + FIELDS + "} x",
    "second value": "{" + FIELDS + "} {}",
    "tab indented": "\t\n\t{" + FIELDS + "}",
    "trailing nul": "{" + FIELDS + "}\x00",
    "duplicate flag": "{" + FIELDS + "," + FIELDS + "}",
    "duplicate flag field": '{"@f":{"variations":{"a":1},"variations":{"a":2},"defaultRule":{"variation":"a"}}}',
    "key with del": '{"@f\x7f":{"variations":{"a":1},"defaultRule":{"variation":"a"}}}',
    "percentage 1e999": '{"@f":{"variations":{"a":1},"defaultRule":{"percentage":{"a":1e999}}}}',
    "unknown 1e999": '{"@f":{"variations":{"a":1},"zz":1e999,"defaultRule":{"variation":"a"}}}',
}
cases += [{"slot": "json", "form": name, "yaml": text} for name, text in JSON_FILES.items()]


CONTEXTS = [{"targetingKey": "u"}, {"targetingKey": "u", "k": "x"}]


def open_url(target, timeout):
    """urlopen for http and https only; `target` is a URL or a Request."""
    url = target.full_url if isinstance(target, urllib.request.Request) else target
    scheme = urllib.parse.urlsplit(url).scheme
    if scheme not in ("http", "https"):
        raise ValueError(f"refused URL scheme {scheme!r} in {url!r}: only http and https are allowed")
    return urllib.request.urlopen(target, timeout=timeout)  # nosec B310  # scheme checked above


def free_port():
    """A port the system gives as free now, so that two runs on one machine do not clash."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def run(relay, work, out, port):
    files = os.path.join(work, "files")
    shutil.rmtree(files, ignore_errors=True)
    os.makedirs(files + "/flagsets")
    for i, c in enumerate(cases):
        # a key of this run only
        c["key"] = secrets.token_hex(16)
        c["text"] = c["yaml"].replace("@", f"c{i}_")
        with open(f"{files}/f{i}.yaml", "w", newline="") as f:
            f.write(c["text"])
        with open(f"{files}/flagsets/s{i}.yaml", "w") as f:
            f.write(f"name: s{i}\napiKeys: [{c['key']}]\nflags:\n  - key: f{i}.yaml\n")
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
            req.add_header("X-API-Key", cases[i]["key"])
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
    run(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4] if len(sys.argv) > 4 else free_port())
