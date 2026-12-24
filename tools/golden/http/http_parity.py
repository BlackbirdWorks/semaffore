#!/usr/bin/env python3 -I
"""usage: http_parity.py <relay-binary> <work-dir> <fixtures-dir> [port]

Serves flag sets from a real relay, sends raw request bytes and records what it answers:
if_none_match.jsonl (conditional and date headers) and unauthorized.jsonl (the headers of every 401)."""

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
port = int(sys.argv[4]) if len(sys.argv) > 4 else 18740
b64 = lambda data: base64.b64encode(data).decode()
KEY = b64(b"tenant-key")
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
    def __init__(self, state):
        root = os.path.join(work, state)
        shutil.rmtree(root, ignore_errors=True)
        os.makedirs(root + "/flagsets")
        with open(root + "/f.yaml", "w") as file:
            file.write(FLAGS)
        for name, keyed in STATES[state]:
            keys = f"apiKeys: [{base64.b64decode(KEY).decode()}]\n" if keyed else "public: true\n"
            with open(f"{root}/flagsets/{name}.yaml", "w") as file:
                file.write(f"name: {name}\n{keys}flags:\n  - key: f.yaml\n")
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
        for label, key in [("none", None), ("wrong", b"wrong"), ("bearer", b"Bearer wrong"),
                           ("raw", b"raw"), ("key", base64.b64decode(KEY))]:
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
