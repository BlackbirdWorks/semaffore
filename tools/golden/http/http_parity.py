#!/usr/bin/env python3 -I
"""usage: http_parity.py <relay-binary> <work-dir> <fixtures-dir> [port]

Serves flag sets from a real relay, sends raw request bytes and records what it answers:
if_none_match.jsonl (conditional and date headers), unauthorized.jsonl (the headers of every 401) and
auth_states.jsonl (which request is served for which flag set states; the state, key and route of each row are read
from the recorded file of crates/semaffore/tests/fixtures)."""

import base64
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

binary, work, out = sys.argv[1], sys.argv[2], sys.argv[3]
if len(sys.argv) > 4:
    port = int(sys.argv[4])
else:
    # a port the system gives as free now, so that two runs on one machine do not clash
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
b64 = lambda data: base64.b64encode(data).decode()
# test keys, base64: the flag set key, a key no set has, a value sent with no scheme
KEY, WRONG, RAW = "dGVuYW50LWtleQ==", "d3Jvbmc=", "cmF3"
FLAGS = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n"
BULK, SINGLE = "/ofrep/v1/evaluate/flags", "/ofrep/v1/evaluate/flags/f"
BODY = b'{"context":{"targetingKey":"u"}}'
STATES = {
    "no-sets": [],
    "keyed": [("s", True)],
    "public": [("s", False)],
    "keyed+public": [("s", True), ("t", False)],
}


def exchange(path, headers, method="POST"):
    """One request written byte for byte; the status, the headers and the body of the answer."""
    head = f"{method} {path} HTTP/1.1\r\nHost: relay\r\nConnection: close\r\n".encode()
    head += b"".join(name.encode() + b": " + value + b"\r\n" for name, value in headers)
    head += f"Content-Type: application/json\r\nContent-Length: {len(BODY)}\r\n\r\n".encode()
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        sock.sendall(head + BODY)
        data = b""
        while chunk := sock.recv(65536):
            data += chunk
    top, _, body = data.partition(b"\r\n\r\n")
    lines = top.decode("latin-1").split("\r\n")
    found = [(n.lower(), v.strip()) for n, v in (line.split(":", 1) for line in lines[1:])]
    return int(lines[0].split()[1]), sorted(found), body


class Relay:
    def __init__(self, state, files=None):
        root = os.path.join(work, state)
        shutil.rmtree(root, ignore_errors=True)
        os.makedirs(root + "/flagsets")
        if files is None:
            files = {"f.yaml": FLAGS}
            for name, keyed in STATES[state]:
                keys = f"apiKeys: [{base64.b64decode(KEY).decode()}]\n" if keyed else "public: true\n"
                files[f"flagsets/{name}.yaml"] = f"name: {name}\n{keys}flags:\n  - key: f.yaml\n"
        for path, content in files.items():
            with open(f"{root}/{path}", "w", encoding="utf-8") as file:
                file.write(content)
        with open(root + ".bootstrap.yaml", "w") as file:
            file.write(
                f"version: 2\nconnections:\n  control: {{type: file, path: {root}}}\nflagSets:\n"
                "  jitter: 0\n  sources:\n    - {connection: control, prefix: flagsets/}\nserver:\n"
                f'  listeners:\n    - {{name: api, address: "127.0.0.1:{port}"}}\n'
            )
        self.env = dict(os.environ, SEMAPHORE_CONFIG=root + ".bootstrap.yaml")
        self.log = root + ".log"

    def __enter__(self):
        with open(self.log, "w") as log:
            self.process = subprocess.Popen([binary], env=self.env, stdout=log, stderr=log)
        for _ in range(100):
            time.sleep(0.2)
            try:
                if exchange("/readyz", [], "GET")[0] == 200:
                    break
            except OSError:
                pass
        time.sleep(0.5)
        return self

    def __exit__(self, *_):
        self.process.send_signal(signal.SIGTERM)
        self.process.wait(30)


def inm_cases(tag):
    """Lists of If-None-Match lines; `tag` is the current ETag, quotes included."""
    t, bare = tag.encode(), tag[1:-1].encode()
    e = "é".encode()
    w = b"W/" + t
    singles = [
        # the forms of the issue
        t, w, b"*", b'"other"', bare, b"", b",", b",,", t + b", " + b'"b"', b'"a", ' + t,
        b'"x,' + t + b',y"', b'"a,*,b"', b'"open, ' + t, b'"open, *', b'"' + e + b'", ' + t,
        t + b', "' + e + b'"', b'"*"', b"W/*", b'"a", *', b'*, "a"', b'"a"x, ' + t, b"abc , " + t,
        b"W/", b"w/" + t, t.upper(), t + b', "x',
        # weak forms
        b"W/W/" + t, b"W/ " + t, b"W " + t, b"/W" + t, b'"a", ' + w, w + b', "a"', b'W/"a", ' + w,
        b"W/" + bare, b'W/"' + bare, b"w/*", b"W/*, " + t, b"W/W/*",
        # star
        b"**", b"* ", b" *", b"*x", b"x*", b"* x", b'*"', b'"*', b'*", ' + t, b'"*", ' + t,
        b'"*", *', b"*;", b"'*'", b"*, *",
        # empty elements and separators
        b",,," + t, t + b",,,", b" , , " + t, b", ,", b" ", t + b",", b"," + t, t + b" " + t,
        t + b";" + t, b'"a";' + t, b'"a" ' + t, b'"a"' + t, t + b'"a"', b'"a",' + t, b'""', b'"", ' + t,
        b'""' + t, b'"""', b'""", ' + t, b'"' + t, t + b'"', b'"' + t + b'"', b'"a""b", ' + t,
        b'"a" x "b", ' + t, b'"a"x', b'"a" "b", ' + t,
        # spaces and tabs
        b"\t" + t, t + b"\t", b"\t*\t", b'"a"\t,\t' + t, b'"a"\t' + t, b"x\t, " + t, b"x \t," + t,
        t + b" \t , x", b'"a b", ' + t, b'"a\tb", ' + t, b"a b, " + t, t[:-1] + b' "', b'"a" \t, *',
        b"W/\t" + t, b"*\t,x", b'"a"\t x, ' + t,
        # quotes
        b'"', b'x", ' + t, b'x"y, ' + t, b'x", "' + t, b'a"b,c"d, ' + t, b'"a,b,c", ' + t,
        b'"a,' + bare + b'"', b"'" + t + b"'", b"\\" + t, b'"a\\", ' + t, b'"a\\"b", ' + t,
        bare + b", " + t, b'"' + bare, bare + b'"', t[:-1], t[1:], t[:-2] + b'"',
        # bytes of 0x80 and above
        e, e + b", " + t, t + b", " + e, b"\x80", b"\x80, " + t, b"\xff, " + t, b'"\xff", ' + t,
        b'"\x80\x81", ' + t, b"\xa0*", b"\xa0" + t, t + b"\xa0", b"\xc2\xa0*", b"\xc2\x85" + t,
        b'"a"\xa0, ' + t, b'"a"\xa0', b"W/\x80, " + t, b"\xef\xbb\xbf" + t, b'"open \xe9, ' + t,
        b"*\x80", b"\xe2\x80\x8b*",
        # control bytes
        b"\x01" + t, t + b"\x01", b"\x00", b"a\x7fb, " + t, b"a\x0bb, " + t, b"a\x0cb, " + t,
        b"\x1f*", b'"a\rb", ' + t,
        # long lists
        b'"a", ' * 1000 + t, b'"a", ' * 1000 + b'"b"', b"," * 8000 + t, b'"' * 4000,
        b'"a' * 2000, b'"a"x,' * 1500 + t, b" " * 4000 + t, b'"' + b"a," * 4000 + b'", ' + t,
        b'"' + b"a," * 4000, b"a" * 16000 + b"," + t, t + b', "' + b"z" * 16000,
    ]
    cases = [[line] for line in singles]
    a, open_quote = b'"a"', b'"open'
    cases += [
        [a, t], [t, a], [a, a], [b"*", a], [a, b"*"], [open_quote, t], [t, open_quote],
        [open_quote, b"*"], [a + b",", t], [b"", t], [b"", b""], [b'"x,', bare], [b'"x', t + b'"'],
        [t[:-4], t[-4:]], [b'"a"x', t], [e, t], [b"\xff", w], [a, b'"b", ' + t], [a] * 40 + [t],
        [a] * 90 + [t],
    ]
    return cases


def dates():
    """Date and other conditional headers: 24 forms."""
    past, future = b"Mon, 01 Jan 2001 00:00:00 GMT", b"Fri, 01 Jan 2100 00:00:00 GMT"
    values = [past, future, b"Friday, 01-Jan-99 00:00:00 GMT", b"Fri Jan  1 00:00:00 2100",
              b"2100-01-01T00:00:00Z", b"0", b"*", b"not a date"]
    names = ["If-Modified-Since", "If-Unmodified-Since", "If-Range"]
    return [(name, value) for name in names for value in values]


def lines_of(headers):
    return [[name, b64(value)] for name, value in headers]


with Relay("public") as _:
    status, headers, _ = exchange(BULK, [])
    tag = dict(headers)["etag"]
    rows = [{"tag": tag, "flags": FLAGS}]
    requests = [(BULK, [("If-None-Match", line) for line in case]) for case in inm_cases(tag)]
    requests += [(SINGLE, [("If-None-Match", v)]) for v in (tag.encode(), b"*", b"W/" + tag.encode())]
    requests += [(BULK, [header]) for header in dates()]
    requests += [(BULK, [("If-Match", v)]) for v in (tag.encode(), b'"other"', b"*")]
    for path, headers in requests:
        status, found, _ = exchange(path, headers)
        rows.append({"path": path, "headers": lines_of(headers), "status": status,
                     "etag": "etag" in dict(found)})
with open(os.path.join(out, "if_none_match.jsonl"), "w") as file:
    file.writelines(json.dumps(row) + "\n" for row in rows)

rows = []
for state in STATES:
    with Relay(state) as _:
        for label, key in [("none", None), ("wrong", base64.b64decode(WRONG)),
                           ("bearer", b"Bearer " + base64.b64decode(WRONG)), ("raw", base64.b64decode(RAW)), ("key", base64.b64decode(KEY))]:
            name = "Authorization" if label in ("bearer", "raw") else "X-API-Key"
            sent = [(name, key)] if key else []
            for route, path in [("bulk", BULK), ("single", SINGLE)]:
                status, found, body = exchange(path, sent)
                # the date and the two version headers differ by run and by product: the name is kept
                varies = ("date", "x-semaphore-version", "x-gofeatureflag-version")
                found = [[n, "" if n in varies else v] for n, v in found]
                rows.append({"state": state, "request": label, "route": route, "status": status,
                             "headers": found, "body": body.decode()})
with open(os.path.join(out, "unauthorized.jsonl"), "w") as file:
    file.writelines(json.dumps(row) + "\n" for row in rows)


# the flag set states of crates/semaffore/tests/relay/key_auth.rs, and the keys its rows name by a label
K1, K2 = (base64.b64decode(key).decode() for key in ("azE=", "azI="))
GOOD = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n"
OTHER = "g:\n  variations:\n    a: 2\n  defaultRule:\n    variation: a\n"
BAD = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: zz\n"
# one key with a letter outside ASCII, as UTF-8 and as Latin-1
UTF8_KEY, LATIN1_KEY = (base64.b64decode(key) for key in ("a8OpeQ==", "a+l5"))


def flag_set(name, file, keys):
    """A flag set file; keys None says public with no apiKeys, "" public with an empty list."""
    if keys is None:
        line = "public: true\n"
    elif keys == "":
        line = "public: true\napiKeys: []\n"
    else:
        line = f"apiKeys: [{keys}]\n"
    return f"name: {name}\n{line}flags:\n  - key: {file}\n"


def state_files(state):
    good, other, bad = ("good.yaml", GOOD), ("good2.yaml", OTHER), ("bad.yaml", BAD)

    def s(file, keys, name="s"):
        return ("flagsets/s.yaml", flag_set(name, file, keys))

    def t(file, keys):
        return ("flagsets/t.yaml", flag_set("t", file, keys))

    states = {
        "none": [good],
        "refused-k1": [s("bad.yaml", K1), bad],
        "refused-k1+served-k2": [s("bad.yaml", K1), t("good.yaml", K2), bad, good],
        "refused-nokeys": [s("bad.yaml", None), bad],
        "served-k2+refused-nokeys": [s("bad.yaml", None), t("good.yaml", K2), bad, good],
        "public+refused-k1": [s("bad.yaml", K1), t("good.yaml", None), bad, good],
        "badname-k1": [s("good.yaml", K1, "Bad_Name"), good],
        "emptykeys": [s("good.yaml", ""), good],
        "dup-key": [s("good.yaml", f"{K1}, {K1}"), good],
        "empty-key": [s("good.yaml", f'{K1}, ""'), good],
        "two-sets": [s("good.yaml", K1), t("good2.yaml", K2), good, other],
        "public-only": [t("good2.yaml", None), other],
        "utf8-key": [s("good.yaml", UTF8_KEY.decode()), good],
        "two-sets-public": [s("good.yaml", K1), t("good2.yaml", None), good, other],
    }
    return dict(states[state])


def key_headers(label):
    named = {"k1": K1.encode(), "k2": K2.encode(), "wrong": base64.b64decode(WRONG), "   ": b"   ", "utf8": UTF8_KEY,
             "latin1": LATIN1_KEY}
    if label in named:
        return [("X-Api-Key", named[label])]
    if label in ("b-utf8", "b-latin1"):
        return [("Authorization", b"Bearer " + (UTF8_KEY if label == "b-utf8" else LATIN1_KEY))]
    if label:
        raise SystemExit(f"no key labelled {label}")
    return []


ROUTES = {"single": BULK + "/f", "singleg": BULK + "/g", "bulk": BULK}
recorded = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        "../../../crates/semaffore/tests/fixtures/auth_states.jsonl")
with open(recorded, encoding="utf-8") as file:
    inputs = [json.loads(line) for line in file]
rows = [None] * len(inputs)
for state in dict.fromkeys(row["state"] for row in inputs):
    with Relay(state, state_files(state)) as _:
        for at, row in ((at, row) for at, row in enumerate(inputs) if row["state"] == state):
            status, _, body = exchange(ROUTES[row["route"]], key_headers(row["key"]))
            want = body.decode().strip()
            if status == 200:
                answer = json.loads(body)
                if row["route"] == "bulk":
                    want = "flags:" + ",".join(sorted(flag["key"] for flag in answer["flags"]))
                else:
                    want = "key:" + answer["key"]
            rows[at] = {"state": state, "key": row["key"], "route": row["route"], "status": status, "want": want}
with open(os.path.join(out, "auth_states.jsonl"), "w") as file:
    file.writelines(json.dumps(row) + "\n" for row in rows)
