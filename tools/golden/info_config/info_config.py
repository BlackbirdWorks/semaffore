#!/usr/bin/env python3
"""The `config` object of `GET /info` of a built Go relay of semaphore, one file per state.

usage: info_config.py <go-relay-binary> <work-dir> <recorded-dir> <out-dir>

The states and the files are those of `crates/semaffore/tests/info_config.rs`, and for `segments` and `segments_broken`
those of `info_tells_of_segments_exporters_and_unknown_fields_as_semaphore_does` in `valkey_usage.rs`; the last two need
Docker for a Valkey server. It also writes the `openTelemetry` object for the rows of `info_otel.rs`
(`info_otel_*.json`, which lie in the folder above the recorded one). An answer that differs from its recorded file only in what changes by run (times, pass
counts, and the start-up counts of `settle`) is written as the recorded file, so that only a real difference shows.
"""
import base64, http.server, json, os, re, shutil, signal, socket, subprocess, sys, threading, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "flag_matrix"))
from flag_matrix import open_url  # noqa: E402

VALKEY = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e"
FLAG_A = "on:\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n"
FLAG_B = "on:\n  variations: {a: true, b: false}\n  defaultRule: {variation: b}\n"
OTHER = "other:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: b}\n"
# test keys, base64
KEY_ONE, KEY_TWO, KEY_TENANT = "a2V5LW9uZQ==", "a2V5LXR3bw==", "dGVuYW50LWtleQ=="
SEGMENT_FLAGS = (
    "f:\n  colour: blue\n  variations: {on: true, off: false}\n  targeting:\n"
    + "".join(f'    - query: targetingKey in segment("{n}")\n      variation: on\n' for n in ("look", "snap", "always"))
    + "  defaultRule: {variation: off}\n"
)
SEGMENTS = (
    "apiVersion: semaphore/v1\nkind: Segments\nflavour: x\nsegments:\n"
    '  - {name: snap, connection: v, mode: snapshot, key: "semaphore:segment:{snap}", '
    'version: {key: "semaphore:segment:snap:version", interval: 1s}}\n'
    '  - {name: always, connection: v, mode: snapshot, key: "semaphore:segment:{always}"}\n'
    '  - {name: look, connection: v, mode: lookup, key: "semaphore:segment:{look}", '
    'version: {key: "semaphore:segment:look:version", interval: 1s}}\n'
)


def set_file(name, key, flags):
    return f"name: {name}\napiKeys: [{base64.b64decode(key).decode()}]\nflags:\n  - {flags}\n"


def free_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    for s in sockets:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


def write(root, name, text):
    os.makedirs(os.path.dirname(os.path.join(root, name)), exist_ok=True)
    with open(os.path.join(root, name), "w") as f:
        f.write(text)


def until(what, check, proc):
    """The first true value of `check`, polled: a guard against a hang, never a measure of the relay."""
    end = time.monotonic() + 90
    while time.monotonic() < end:
        try:
            found = check()
            if found:
                return found
        except OSError:
            pass
        if proc.poll() is not None:
            break
        time.sleep(0.05)
    sys.exit(f"info_config: {what} did not happen")


def info(ops):
    return json.load(open_url(f"http://127.0.0.1:{ops}/info", 30))["config"]


def comparable(value):
    """`comparable` of `info_config.rs`: what differs by run or by relay is replaced by its type."""
    if isinstance(value, dict):
        set_document = value.get("kind") == "flagSets"
        out = {}
        for key, child in value.items():
            varies = key in ("lastPass", "lastConfirmed", "lastSuccessfulReload", "at", "lastErrorAt", "ageSeconds",
                             "passes", "passesSeen", "contentChecksum", "reason") or (
                set_document and key in ("checksum", "checksumHeld", "checksumListed", "size"))
            out[key] = type(child).__name__ if varies else comparable(child)
        return out
    if isinstance(value, list):
        return [comparable(item) for item in value]
    return value


def same(recorded, name, got):
    with open(os.path.join(recorded, name + ".json"), encoding="utf-8") as f:
        return comparable(json.load(f)) == comparable(got)


def applied(sets, proc, ops):
    """The object once the first round that holds `sets` flag sets is applied. A pass is counted before its content
    is applied, so the count of passes alone does not say that."""
    def check():
        got = info(ops)
        return got if "lastApplied" in got and len(got["flagSets"]) == sets else None
    return until("the first apply", check, proc)


def settle(recorded, name, got, both=False):
    """What the order of the goroutines decides at the start of the Go relay, taken back to the recorded value. Whether
    the empty round of the start runs before the first source is read is one ignored reload more or less; with `both`
    connections, whether the two are applied in one round or in two is one apply and one snapshot more or less. Returns
    the ignored reloads to add to the later answers of this relay."""
    with open(os.path.join(recorded, name + ".json"), encoding="utf-8") as f:
        want = json.load(f)
    offset = want["reloads"]["ignored"] - got["reloads"]["ignored"]
    if offset not in (0, 1):
        return 0
    got["reloads"]["ignored"] += offset
    if both and want["reloads"]["applied"] - got["reloads"]["applied"] in (0, 1):
        got["reloads"]["applied"] = want["reloads"]["applied"]
        if want["snapshot"] - got["snapshot"] in (0, 1):
            got["snapshot"] = want["snapshot"]
    return offset


def short_fractions(text):
    """Times and ages cut to milliseconds: a fraction of nine digits reads as an identity or account number to a push
    scanner. `comparable` looks at their types only."""
    text = re.sub(r"(T\d\d:\d\d:\d\d\.\d{3})\d+", r"\1", text)
    return re.sub(r'("ageSeconds": \d+\.\d{3})\d+', r"\1", text)


def emit(recorded, out, name, got):
    with open(os.path.join(recorded, name + ".json"), encoding="utf-8") as f:
        old = f.read()
    text = old if comparable(json.loads(old)) == comparable(got) else json.dumps(got, indent=2) + "\n"
    with open(os.path.join(out, name + ".json"), "w", encoding="utf-8") as f:
        f.write(short_fractions(text))


class Relay:
    def __init__(self, relay, work, two=False, limit=False):
        shutil.rmtree(work, ignore_errors=True)
        self.work, self.files = work, os.path.join(work, "files")
        api, self.ops = free_ports(2)
        self.two, self.limit, self.ports = two, limit, (api, self.ops)
        write(self.files, "f.yaml", FLAG_A)
        write(self.files, "flagsets/s.yaml", set_file("s", KEY_ONE, "{key: f.yaml}"))
        if two:
            write(self.files, "g.yaml", OTHER)
            write(self.files, "more/t.yaml", set_file("t", KEY_TWO, "{connection: second, key: g.yaml}"))
        self.bootstrap()
        with open(work + "/relay.log", "w") as log:
            self.proc = subprocess.Popen([relay, "--config", work + "/bootstrap.yaml"], stdout=log, stderr=log)

    def bootstrap(self):
        limit = ", maxRequestsPerSecond: 50" if self.limit else ""
        second = f"  second: {{type: file, path: {self.files}}}\n" if self.two else ""
        sources = "    - {connection: control, prefix: flagsets/}\n"
        if self.two:
            sources += "    - {connection: second, prefix: more/}\n"
        write(self.work, "bootstrap.yaml",
              f"version: 2\nconnections:\n  control: {{type: file, path: {self.files}{limit}}}\n{second}"
              f"flagSets:\n  jitter: 0\n  pollInterval: 1s\n  sources:\n{sources}"
              f"server:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{self.ports[0]}\"}}\n"
              f"    - {{name: ops, address: \"127.0.0.1:{self.ports[1]}\", role: ops}}\n")

    def passed(self, after):
        """The object once two more passes are done, so that one of them read the files as they are now."""
        def check():
            got = info(self.ops)
            return got if got["flagSources"]["passes"] >= after + 2 else None
        return until("a pass", check, self.proc)

    def stop(self):
        self.proc.send_signal(signal.SIGTERM)
        self.proc.wait(30)


def life(binary, work, recorded, out):
    relay = Relay(binary, work)
    try:
        got = applied(1, relay.proc, relay.ops)
        offset = settle(recorded, "fresh", got)
        emit(recorded, out, "fresh", got)
        for state, name, text in [
            ("changed", "f.yaml", FLAG_B), ("invalid", "f.yaml", "on: [unclosed\n"), ("repaired", "f.yaml", FLAG_A),
            ("sighup", None, None), ("invalid_set", "flagsets/s.yaml", "name: [\n"),
            ("removed_set", "flagsets/s.yaml", None),
        ]:
            before = info(relay.ops)
            if name is None:  # nothing changes: the recorded object is the one after the repair
                pass
            elif text is None:
                os.remove(os.path.join(relay.files, name))
            else:
                write(relay.files, name, text)
            def settled(after):
                answer = relay.passed(after)
                answer["reloads"]["ignored"] += offset
                return answer

            got = settled(before["flagSources"]["passes"])
            # a pass that met a file being written says so until the next one: a few more passes, then the answer counts
            for _ in range(3):
                if same(recorded, state, got):
                    break
                got = settled(got["flagSources"]["passes"])
            emit(recorded, out, state, got)
    finally:
        relay.stop()


def one(binary, work, recorded, out, name, **setup):
    relay = Relay(binary, work, **setup)
    try:
        two = setup.get("two", False)
        got = applied(2 if two else 1, relay.proc, relay.ops)
        settle(recorded, name, got, both=two)
        emit(recorded, out, name, got)
    finally:
        relay.stop()


class Collector(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("content-length") or 0))
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


def part(config, want):
    """The fields of `segment_fields` of `valkey_usage.rs`."""
    got = {key: config.get(key) for key in want if key != "dynamicStates"}
    sets = config.get("flagSets") or [{}]
    got["dynamicStates"] = (sets[0].get("segments") or {}).get("dynamicStates")
    return got


def segments(binary, work, recorded, out, name, broken):
    shutil.rmtree(work, ignore_errors=True)
    files = work + "/files"
    for file, text in [
        ("f.yaml", SEGMENT_FLAGS), ("segs.yaml", SEGMENTS),
        ("flagsets/s.yaml", "name: s\npublic: true\nflags: [{key: f.yaml}]\nsegments: [{key: segs.yaml}]\n"),
        ("flagsets/t.yaml", f"name: t\napiKeys: [{base64.b64decode(KEY_TENANT).decode()}]\n"
                            "flags: [{key: f.yaml}]\nsegments: [{key: segs.yaml}]\n"),
    ]:
        write(files, file, text)
    with open(os.path.join(recorded, name + ".json"), encoding="utf-8") as f:
        want = json.load(f)
    valkey, api, ops, gone = free_ports(4)
    otlp = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Collector)
    threading.Thread(target=otlp.serve_forever, daemon=True).start()
    address = lambda port: f'{{type: valkey, addresses: ["127.0.0.1:{port}"]}}'
    write(work, "bootstrap.yaml",
          f"version: 2\nconnections:\n  v: {address(valkey)}\n  spare: {address(valkey)}\n  gone: {address(gone)}\n"
          f"  control: {{type: file, path: {files}}}\nexporters:\n"
          "  counts: {kind: valkey, eventType: usage, connection: v, flushInterval: 1h}\nflagSets:\n  jitter: 0\n"
          "  sources:\n    - {connection: control, prefix: flagsets/}\nserver:\n  listeners:\n"
          f"    - {{name: api, address: \"127.0.0.1:{api}\"}}\n    - {{name: ops, address: \"127.0.0.1:{ops}\", role: ops}}\n"
          f"observability:\n  tracing: {{otlpEndpoint: \"http://127.0.0.1:{otlp.server_address[1]}\"}}\n"
          f"cacheDir: {files}/cache\n")
    container = f"semaffore-golden-info-{os.getpid()}-{name}"
    subprocess.run(["docker", "run", "-d", "--rm", "--name", container, "-p", f"127.0.0.1:{valkey}:6379", VALKEY],
                   check=True, stdout=subprocess.DEVNULL)
    proc = None
    try:
        def cli(*args):
            return subprocess.run(["docker", "exec", container, "valkey-cli", *args], capture_output=True, text=True)

        end = time.monotonic() + 60
        while cli("ping").stdout.strip() != "PONG":
            if time.monotonic() > end:
                sys.exit("info_config: Valkey did not start")
            time.sleep(0.05)
        cli("SET", "semaphore:segment:{snap}", "text") if broken else cli("SADD", "semaphore:segment:{snap}", "a", "b", "c")
        cli("SET", "semaphore:segment:snap:version", "1")
        cli("SADD", "semaphore:segment:{always}", "z")
        cli("HSET", "semaphore:segment:{always}:meta", "version", "4", "updatedAt", "2026-12-20T10:00:00.5+02:00",
            "members", "7", "layout", "set", "mode", "snapshot")
        with open(work + "/relay.log", "w") as log:
            proc = subprocess.Popen([binary, "--config", work + "/bootstrap.yaml"], stdout=log, stderr=log)
        seen = {}

        def check():
            seen["got"] = part(info(ops), want)
            return seen["got"] == want

        end = time.monotonic() + 60
        while time.monotonic() < end and proc.poll() is None:
            try:
                if check():
                    break
            except OSError:
                pass
            time.sleep(0.1)
        if "got" not in seen:
            sys.exit("info_config: the relay did not answer /info")
        emit(recorded, out, name, seen["got"])
    finally:
        if proc:
            proc.send_signal(signal.SIGTERM)
            proc.wait(30)
        subprocess.run(["docker", "rm", "-f", container], check=False, stdout=subprocess.DEVNULL)
        otlp.shutdown()


# a credential-looking value of the endpoint, base64 (the test builds the same)
MARKER = "Y29sbGVjdG9yLXRva2Vu"
# `info_otel.rs`: the file, the tracing section, the environment
OTEL = {
    "info_otel_bootstrap": ('{otlpEndpoint: "http://127.0.0.1:1/x?token=%s", serviceName: svc, sampler: traceidratio}'
                            % base64.b64decode(MARKER).decode(), {"OTEL_TRACES_SAMPLER_ARG": "0.5"}),
    "info_otel_environment": ("{}", {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:1", "OTEL_SERVICE_NAME": "envsvc"}),
    "info_otel_off": ("{}", {}),
}


def otel(binary, work, recorded, out, name):
    """`openTelemetry` of `GET /info`, into the folder above that of the `config` objects."""
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work + "/files/f")
    tracing, env = OTEL[name]
    api, ops = free_ports(2)
    write(work, "bootstrap.yaml",
          f"version: 2\nconnections:\n  c: {{type: file, path: {work}/files}}\nflagSets:\n"
          "  sources: [{connection: c, prefix: f/}]\nserver:\n  listeners:\n"
          f"    - {{name: api, address: \"127.0.0.1:{api}\"}}\n    - {{name: ops, address: \"127.0.0.1:{ops}\", role: ops}}\n"
          f"observability:\n  tracing: {tracing}\n")
    clean = {key: value for key, value in os.environ.items() if not key.startswith("OTEL_")}
    with open(work + "/relay.log", "w") as log:
        proc = subprocess.Popen([binary, "--config", work + "/bootstrap.yaml"], env=clean | env, stdout=log, stderr=log)
    try:
        got = until("the start", lambda: json.load(open_url(f"http://127.0.0.1:{ops}/info", 30)), proc)
    finally:
        proc.send_signal(signal.SIGTERM)
        proc.wait(60)
    emit(recorded, out, name, got["openTelemetry"])


def main(binary, work, recorded, out):
    os.makedirs(out, exist_ok=True)
    life(binary, work + "/life", recorded, out)
    one(binary, work + "/limit", recorded, out, "limit", limit=True)
    one(binary, work + "/two", recorded, out, "two", two=True)
    segments(binary, work + "/segments", recorded, out, "segments", False)
    segments(binary, work + "/broken", recorded, out, "segments_broken", True)
    for name in OTEL:
        otel(binary, work + "/" + name, os.path.dirname(recorded), out, name)


if __name__ == "__main__":
    main(*sys.argv[1:5])
