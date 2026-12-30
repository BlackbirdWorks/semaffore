#!/usr/bin/env python3
"""Flag set files served by a built Go relay of semaphore, and the API keys that open each.

usage: set_file.py <go-relay-binary> <work-dir> <rows-out.jsonl[.b64]>

Each file is a flag set of its own relay. It is asked without a key and with each candidate key. A row holds the name,
the text (base64), whether the set is public and, for each candidate key (base64), whether it opened the set. The rows
are written as base64 for an output name that ends in `.b64`. Kept as
`crates/semaffore-config/tests/golden/set_file_rows.jsonl.b64`.
"""
import base64, http.client, json, os, shutil, signal, socket, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "flag_matrix"))
import flag_matrix  # noqa: E402

FLAG = "pf:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
FLAGS = '"flags":[{"key":"f.yaml"}]'
# the key the files name, kept as base64 so that no scanner takes it for one
REAL = base64.b64decode("cmVhbA==").decode()


def cases():
    out = []
    values = dict(flag_matrix.JSON_VALUES)
    values |= {"string": '"abc"', "int": "123", "float": "1.50", "false": "false", "exp": "1E+3"}
    for name, v in values.items():
        out.append(("key " + name, '{"apiKeys":[%s],%s}' % (v, FLAGS), v))
        out.append(("key and another " + name, '{"apiKeys":[%s,"@key"],%s}' % (v, FLAGS), v))
    for name, keys in {
        "null list": "null", "empty list": "[]", "two nulls": "[null,null]", "null and empty": '[null,""]',
        "empty": '[""]', "int and string twice": '[123,"123"]', "scalar": "123", "map": "{}", "nested": "[[1]]",
        "string scalar": '"abc"', "object item": '[{"a":1}]',
    }.items():
        out.append(("keys " + name, '{"apiKeys":%s,%s}' % (keys, FLAGS), keys.strip("[]")))
    for v in [
        "~", "null", "Null", "NULL", "", "0x1A", "0o17", "0b11", "017", "1_000", "TRUE", "yes", "on", ".nan", ".inf",
        "-.Inf", "2024-01-01", "2024-01-01T10:00:00Z", "+5", "-0", "12:30", "!!int 5", "!!str 5", "!!str null",
        "!!null x", '!!null ""', "!!binary aGVsbG8=", "!!bool yes", "!!int x", "!!float 1", "!custom x",
        "!!timestamp 2024-01-01", "!!seq x", "&a 5", "!!merge <<", "<<", "'null'", '"~"', "|\n    k", ">-\n    k",
    ]:
        out.append(("yaml key " + repr(v), "name: x\napiKeys:\n  - %s\nflags:\n  - key: f.yaml\n" % v, v))
    for name, text in {
        "name number": '{"name":123,"apiKeys":["@key"],%s}' % FLAGS,
        "name bool": '{"name":true,"apiKeys":["@key"],%s}' % FLAGS,
        "name null": '{"name":null,"apiKeys":["@key"],%s}' % FLAGS,
        "null flag entry": '{"apiKeys":["@key"],"flags":[null,{"key":"f.yaml"}]}',
        "null segments": '{"apiKeys":["@key"],"segments":null,%s}' % FLAGS,
        "null segment entry": '{"apiKeys":["@key"],"segments":[null],%s}' % FLAGS,
        "null connection": '{"apiKeys":["@key"],"flags":[{"key":"f.yaml","connection":null}]}',
        "escaped slash key": '{"apiKeys":["a\\/b","@key"],%s}' % FLAGS,
        "escaped slash name": '{"name":"a\\/b","apiKeys":["@key"],%s}' % FLAGS,
        "backslash then slash": '{"apiKeys":["a\\\\/b","@key"],%s}' % FLAGS,
        "null keys and a name": '{"name":"x","apiKeys":null,%s}' % FLAGS,
        "trailing data": '{"apiKeys":["@key"],%s} x' % FLAGS,
        "second value": '{"apiKeys":["@key"],%s} {}' % FLAGS,
        "byte order mark": '\ufeff{"apiKeys":["@key"],%s}' % FLAGS,
        "tab indented": '\t\n\t{"apiKeys":["@key"],%s}' % FLAGS,
        "duplicate field": '{"apiKeys":["@key"],"apiKeys":["b"],%s}' % FLAGS,
        "unknown field": '{"apiKeys":["@key"],"zz":null,%s}' % FLAGS,
        "whole null": "null",
    }.items():
        out.append((name, text, "a/b" if "a\\" in text else REAL))
    out.append(("key tag with a nul", '{"apiKeys":[!!null%%00x k],%s}' % FLAGS, "k"))
    # `public` and who may be served without a key
    for name, head in {
        "true": "public: true", "True": "public: True", "false": "public: false", "null": "public: null",
        "tilde": "public: ~", "yes": "public: yes", "on": "public: on", "one": "public: 1",
        "quoted": 'public: "true"', "list": "public: []", "tagged yes": "public: !!bool yes",
        "tagged text": "public: !!str true", "twice": "public: true\npublic: true",
        "with a key": "public: true\napiKeys: [@key]", "with a null key": "public: true\napiKeys: [~]",
        "with no list": "public: true\napiKeys: []", "with null keys": "public: true\napiKeys: null",
        "false with a key": "public: false\napiKeys: [@key]", "false and no keys": "public: false\napiKeys: []",
    }.items():
        out.append(("public " + name, head + "\nflags:\n  - key: f.yaml\n", REAL))
    for name, keys in {
        "space": '" "', "tab": '"\\t"', "no-break space": '"\\u00a0"', "space beside a key": '" ", @key',
        "alias of a key": "&k @key, *k", "alias of a number": "&n 5, *n",
    }.items():
        out.append(("blank key " + name, "apiKeys: [%s]\nflags:\n  - key: f.yaml\n" % keys, REAL))
    base = "apiKeys: [@key]\nflags:\n  - key: f.yaml\n"
    for name, tail in {
        "second document": "---\nb: 1\n", "second empty": "---\n", "second bad": "---\n[\n",
        "second bad alias": "---\n*nope\n", "end marker": "...\n", "garbage after marker": "...\n}\n",
        "third bad": "---\nb: 1\n---\n[\n", "bad indent": "zz\n",
    }.items():
        out.append(("tail " + name, base + tail, REAL))
    return [(name, text.replace("@key", REAL), written.replace("@key", REAL)) for name, text, written in out]


def candidates(written):
    """the header values to try: the written text, what a reader could make of it, and fixed guesses"""
    found = [written, written.strip("\"'"), REAL, "null", "~", "Null", "NULL", "<nil>", "nil", "true", "false", "True",
             "0", "1", "123", "", "hello", "aGVsbG8=", "16", "26", "15", "1000", "1e3", "1.5", "1.50", "a/b", "a\\/b",
             "a\\\\/b"] + written.split()[-1:]
    try:
        v = json.loads(written)
        found.append(v if isinstance(v, str) else json.dumps(v))
        if isinstance(v, (int, float)):
            found += [str(v), repr(float(v)), "%g" % v] + ([str(int(v))] if v == int(v) else [])
    except (ValueError, OverflowError):
        pass
    keys = []
    for key in found:
        key = key.strip(" \t")
        if len(key) < 200 and all(c == "\t" or c >= " " and c != "\x7f" and not "\ud800" <= c <= "\udfff" for c in key) and key not in keys:
            keys.append(key)
    return keys


class PortTaken(Exception):
    """Another process took the port between the probe and the bind of the relay."""


def serve(relay, work, index, case):
    for attempt in range(3):
        try:
            return serve_once(relay, work, index, case)
        except PortTaken:
            if attempt == 2:
                raise


def serve_once(relay, work, index, case):
    name, text, written = case
    d = os.path.join(work, "set-%d" % index)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d + "/flagsets")
    with open(d + "/f.yaml", "w") as f:
        f.write(FLAG)
    with open(d + "/flagsets/s.yaml", "wb") as f:
        f.write(text.encode("utf-8", "surrogatepass"))
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    with open(d + ".boot.yaml", "w") as f:
        f.write(
            "version: 2\nconnections:\n  control: {type: file, path: %s}\nflagSets:\n  jitter: 0\n  sources:\n"
            "    - {connection: control, prefix: flagsets/}\nserver:\n  listeners:\n    - {name: api, address: \"127.0.0.1:%d\"}\n"
            % (d, port)
        )

    def ask(method, path, key=None):
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        headers = {"Content-Type": "application/json"}
        if key is not None:
            headers["X-API-Key"] = key
        c.request(method, path, '{"context":{"targetingKey":"u"}}' if method == "POST" else None, headers)
        status = c.getresponse().status
        c.close()
        return status

    with open(d + ".log", "w") as log:
        proc = subprocess.Popen([relay], env={"SEMAPHORE_CONFIG": d + ".boot.yaml"}, stdout=log, stderr=log)
        try:
            # a refused set never makes the relay ready: after a while it is asked as it is
            end, listening = time.time() + 40, None
            while time.time() < end:
                try:
                    status = ask("GET", "/readyz")
                    listening = listening or time.time()
                    if status == 200 or time.time() - listening > 6:
                        break
                except OSError:
                    pass
                time.sleep(0.1)
            time.sleep(0.7)
            if proc.poll() is not None:
                with open(d + ".log", errors="replace") as said:
                    if "address already in use" in said.read():
                        raise PortTaken(name)
            code = lambda key: ask("POST", "/ofrep/v1/evaluate/flags", key) == 200
            b64 = lambda t: base64.b64encode(t.encode("utf-8", "surrogatepass")).decode()
            return {
                "name": name,
                "text": b64(text),
                "public": code(None),
                "keys": [[b64(k), code(k.encode("utf-8"))] for k in candidates(written)],
            }
        finally:
            proc.send_signal(signal.SIGTERM)
            proc.wait(15)
            shutil.rmtree(d, ignore_errors=True)


def main(relay, work, out):
    os.makedirs(work, exist_ok=True)
    with ThreadPoolExecutor(8) as pool:
        rows = list(pool.map(lambda item: serve(relay, work, *item), enumerate(cases())))
    text = "".join(json.dumps(row) + "\n" for row in rows).encode()
    if out.endswith(".b64"):
        text = base64.encodebytes(text)  # lines of 76, as `base64 -w 76`
    with open(out, "wb") as f:
        f.write(text)


if __name__ == "__main__":
    main(*sys.argv[1:4])
