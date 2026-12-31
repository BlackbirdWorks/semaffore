#!/usr/bin/env python3
"""Like-for-like comparison of the Rust relay (semaffore) and the Go relay (semaphore).

Stages (all take the run directory as the first argument, `RUN`):
  gen RUN            generate flag sets, flag files, segment files, bootstrap, keys, members
  up RUN             start gopherstack (S3) and Valkey, upload the files, seed the segments
  relay RUN go|rust BIN   run one relay in a container under the pod limits, check, measure, remove it
  down RUN           remove the containers started by `up`
  report RUN         merge the results of both relays into RUN/result.md
Standard library only; needs docker, aws (CLI) and the `loadgen` binary (cargo build --release -p loadgen).
"""
import json
import os
import random
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

SIGNING_FIELD = "secretAccessKey"
SETS = 100
FLAGS = 20
MEMBERS = 1000          # members per segment set in Valkey
POOL = 2000             # ids drawn by the segment case (half are members)
POLL = "30s"
IMAGE_S3 = "ghcr.io/blackbirdworks/gopherstack@sha256:9cd6b3321aa64dad172f08b6b18263f234ee23ed92da0e064e4be8d57331447a"  # gopherstack 1.10.3
IMAGE_VK = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e"  # valkey 9.1
BASE = "debian:stable-slim"
VK_PORT = 16379
API = "127.0.0.1:18080"
BUCKET = "flags"
FIXED_SET = 42
WARM_S, RUN_S_N, CONC = "5", "20", 32
CPUS = os.environ.get("CPUS", "0.5")      # pod limits of the relay container
MEM = os.environ.get("MEM", "250m")


def sh(args, **kw):
    kw.setdefault("check", True)
    kw.setdefault("text", True)
    kw.setdefault("capture_output", True)
    return subprocess.run(args, **kw)


def p(run, *parts):
    return os.path.join(run, *parts)


def open_url(target, timeout):
    """urlopen for http and https only; `target` is a URL or a Request."""
    url = target.full_url if isinstance(target, urllib.request.Request) else target
    scheme = urllib.parse.urlsplit(url).scheme
    if scheme not in ("http", "https"):
        raise ValueError(f"refused URL scheme {scheme!r} in {url!r}: only http and https are allowed")
    return urllib.request.urlopen(target, timeout=timeout)  # nosec B310  # scheme checked above


def load_state(run):
    with open(p(run, "state.json")) as f:
        return json.load(f)


def save_state(run, st):
    with open(p(run, "state.json"), "w") as f:
        json.dump(st, f, indent=1)


def name(i):
    return f"{i:03d}"


# ---------------------------------------------------------------- gen
def gen(run):
    for d in ("sets", "flags", "segs"):
        os.makedirs(p(run, "data", d), exist_ok=True)
    keys = []
    vk = []
    for i in range(SETS):
        n = name(i)
        key = str(uuid.uuid4())  # plain string key, generated at run time
        keys.append(key)
        with open(p(run, "data/sets", f"s{n}.yaml"), "w") as f:
            f.write(f"apiKeys: [{key}]\nflags:\n  - key: flags/f{n}.yaml\n"
                    f"segments:\n  - key: segs/g{n}.yaml\n")
        lines = []
        for j in range(FLAGS):
            fk = f"flag-{j:02d}"
            var = "variations: {enabled: true, disabled: false}"
            if j == 16 or j == 17:  # one targeting rule on a context attribute
                lines.append(f"{fk}:\n  {var}\n  targeting:\n    - {{name: vip, query: 'tier eq \"vip\"', variation: enabled}}\n"
                             f"  defaultRule: {{name: default, variation: disabled}}\n")
            elif j == 18:  # percentage rollout
                lines.append(f"{fk}:\n  {var}\n  defaultRule:\n    name: default\n    percentage: {{enabled: 50, disabled: 50}}\n")
            elif j == 19:  # segment rule on a Valkey lookup segment
                lines.append(f"{fk}:\n  {var}\n  targeting:\n    - {{name: beta, query: 'targetingKey in segment(\"seg-{n}\")', variation: enabled}}\n"
                             f"  defaultRule: {{name: default, variation: disabled}}\n")
            else:
                lines.append(f"{fk}:\n  {var}\n  defaultRule: {{name: default, variation: {'enabled' if j % 2 == 0 else 'disabled'}}}\n")
        with open(p(run, "data/flags", f"f{n}.yaml"), "w") as f:
            f.write("".join(lines))
        with open(p(run, "data/segs", f"g{n}.yaml"), "w") as f:
            f.write(f"apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: seg-{n}, connection: v, mode: lookup}}\n")
        members = " ".join(f"m-{m:04d}" for m in range(MEMBERS))
        vk.append(f"SADD semaphore:segment:{{seg-{n}}} {members}\n")
    with open(p(run, "keys.txt"), "w") as f:
        f.write("\n".join(keys) + "\n")
    with open(p(run, "seed.valkey"), "w") as f:
        f.writelines(vk)
    cred = uuid.uuid4().hex
    with open(p(run, "cred"), "w") as f:
        f.write(cred)
    # body files for oha -Z: one JSON context per line
    rng = random.Random(1)
    with open(p(run, "body-plain.jsonl"), "w") as f:
        for u in range(POOL):
            f.write(json.dumps({"context": {"targetingKey": f"u-{u}", "tier": rng.choice(["vip", "basic"])}}) + "\n")
    with open(p(run, "body-segment.jsonl"), "w") as f:
        for _ in range(POOL):
            f.write(json.dumps({"context": {"targetingKey": f"m-{rng.randrange(POOL):04d}"}}) + "\n")
    with open(p(run, "body-bulk.json"), "w") as f:
        f.write(json.dumps({"context": {"targetingKey": "m-0007", "tier": "vip"}}))
    # one bootstrap for both relays; unchanged
    boot = f"""version: 2
connections:
  s3: {{type: s3, region: us-east-1, endpoint: "ENDPOINT", pathStyle: true, bucket: {BUCKET}, credentials: {{type: static, accessKeyId: {{fromFile: /cfg/cred}}, {SIGNING_FIELD}: {{fromFile: /cfg/cred}}}}}}
  v: {{type: valkey, addresses: ["127.0.0.1:{VK_PORT}"]}}
flagSets:
  pollInterval: {POLL}
  jitter: 0
  sources:
    - {{connection: s3, prefix: sets/}}
server:
  listeners:
    - {{name: api, address: "{API}"}}
"""
    with open(p(run, "bootstrap.tmpl.yaml"), "w") as f:
        f.write(boot)
    with open(p(run, "bootstrap-extra-go.yaml"), "w") as f:
        f.write("  inProcessEvaluation: false\n  streams: {sse: false, websocket: false}\n")
        f.write("observability:\n  metrics: {enabled: false}\n")
    save_state(run, {})
    print("generated", SETS, "sets in", run)


# ---------------------------------------------------------------- up / down
def start(run, st, key, args):
    """`docker run -d`; the id is saved before the result is checked, because a failed start leaves a container too."""
    r = sh(["docker", "run", "-d", *args], check=False)
    st["ids"][key] = r.stdout.strip()
    save_state(run, st)
    r.check_returncode()


def up(run):
    st = load_state(run)
    st["ids"] = ids = {}
    start(run, st, "vk", ["--network", "host", IMAGE_VK, "--port", str(VK_PORT), "--save", ""])
    start(run, st, "s3", ["-p", "127.0.0.1::8000", IMAGE_S3])
    port = sh(["docker", "port", ids["s3"], "8000/tcp"]).stdout.split("\n")[0].rsplit(":", 1)[1]
    endpoint = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            open_url(endpoint + "/_gopherstack/health", 2)
            break
        except Exception:
            time.sleep(0.3)
    cred = open(p(run, "cred")).read()
    env = {
        **os.environ,
        "AWS_ACCESS_KEY_ID": cred,
        "AWS_SECRET_ACCESS_KEY": cred,
        "AWS_DEFAULT_REGION": "us-east-1",
    }
    aws = ["aws", "--endpoint-url", endpoint]
    sh(aws + ["s3", "mb", f"s3://{BUCKET}"], env=env)
    sh(aws + ["s3", "sync", p(run, "data"), f"s3://{BUCKET}", "--only-show-errors"], env=env)
    with open(p(run, "seed.valkey")) as f:
        sh(["docker", "exec", "-i", ids["vk"], "valkey-cli", "-p", str(VK_PORT)], stdin=f)
    n = sh(["docker", "exec", ids["vk"], "valkey-cli", "-p", str(VK_PORT), "SCARD", "semaphore:segment:{seg-007}"]).stdout.strip()
    st["endpoint"] = endpoint
    save_state(run, st)
    print("up: s3", endpoint, "valkey scard", n)


def down(run):
    st = load_state(run)
    for cid in st.get("ids", {}).values():
        sh(["docker", "rm", "-f", cid], check=False)
    st["ids"] = {}
    save_state(run, st)


# ---------------------------------------------------------------- helpers for a relay run
def loadavg():
    return open("/proc/loadavg").read().split()[0]


def http(method, path, key, body=None, headers=None):
    req = urllib.request.Request(f"http://{API}{path}", method=method, data=None if body is None else json.dumps(body).encode())
    req.add_header("X-API-Key", key)
    req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        r = open_url(req, 10)
        return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()


def stats(cid):
    out = sh(["docker", "stats", "--no-stream", "--format", "{{json .}}", cid]).stdout
    j = json.loads(out)
    mem = j["MemUsage"].split("/")[0].strip()
    m = re.match(r"([\d.]+)\s*(\w+)", mem)
    if not m:
        raise ValueError(f"unreadable docker memory usage {mem!r}")
    mult = {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3}[m.group(2)]
    return float(m.group(1)) * mult / 1024**2, float(j["CPUPerc"].rstrip("%"))


def vk_calls(vk):
    out = sh(["docker", "exec", vk, "valkey-cli", "-p", str(VK_PORT), "INFO", "commandstats"]).stdout
    calls = {}
    for line in out.splitlines():
        m = re.match(r"cmdstat_(\w+):calls=(\d+)", line)
        if m:
            calls[m.group(1)] = int(m.group(2))
    return calls


def sample_requests(keys):
    rng = random.Random(7)
    reqs = []
    for _ in range(200):
        i = rng.randrange(SETS)
        kind = rng.choice(["plain", "vip", "pct", "seg", "seg", "bulk", "bulk", "unknown"])
        who = rng.choice(["u-1", "u-2", "u-3", "u-77", "m-0001", "m-0999", "m-1500", "m-1999"])
        ctx = {"context": {"targetingKey": who, "tier": rng.choice(["vip", "basic"])}}
        if kind == "plain":
            reqs.append(("POST", f"/ofrep/v1/evaluate/flags/flag-{rng.randrange(16):02d}", keys[i], ctx))
        elif kind == "vip":
            reqs.append(("POST", f"/ofrep/v1/evaluate/flags/flag-{rng.choice([16, 17])}", keys[i], ctx))
        elif kind == "pct":
            reqs.append(("POST", "/ofrep/v1/evaluate/flags/flag-18", keys[i], ctx))
        elif kind == "seg":
            reqs.append(("POST", "/ofrep/v1/evaluate/flags/flag-19", keys[i], ctx))
        elif kind == "bulk":
            reqs.append(("POST", "/ofrep/v1/evaluate/flags", keys[i], ctx))
        else:
            reqs.append(("POST", "/ofrep/v1/evaluate/flags/nope", keys[i], ctx))
    return reqs


LOADGEN = os.environ.get("LOADGEN", "target/release/loadgen")


def run_load(url, planfile, secs, warm):
    out = sh([LOADGEN, url, planfile, str(CONC), "0", secs], check=False).stdout
    return json.loads(out)


def summarize(j):
    s = j["summary"]
    lat = j["latencyPercentiles"]
    codes = j.get("statusCodeDistribution", {})
    return {
        "rps": s["requestsPerSec"], "p50_ms": (lat["p50"] or 0) * 1000, "p99_ms": (lat["p99"] or 0) * 1000,
        "success_rate": s["successRate"], "codes": codes, "errors": j.get("errorDistribution", {}),
    }


# ---------------------------------------------------------------- relay
def write_config(run, st, kind, binary):
    os.makedirs(p(run, "cfg"), exist_ok=True)
    boot = open(p(run, "bootstrap.tmpl.yaml")).read().replace("ENDPOINT", st["endpoint"])
    if kind == "go":
        boot += open(p(run, "bootstrap-extra-go.yaml")).read()
    with open(p(run, "cfg/bootstrap.yaml"), "w") as f:
        f.write(boot)
    sh(["cp", p(run, "cred"), p(run, "cfg/cred")])
    sh(["cp", binary, p(run, "cfg/relay")])


def start_container(run, kind):
    # the Go relay gets its bootstrap file by flag, the Rust relay by variable, so a Rust build without flags starts too
    relay_args = ["--config", "/cfg/bootstrap.yaml"] if kind == "go" else []
    relay_env = [] if kind == "go" else ["-e", "SEMAPHORE_CONFIG=/cfg/bootstrap.yaml"]
    return sh(["docker", "run", "-d", "--cpus", CPUS, "--memory", MEM, "--network", "host", *relay_env,
               "-v", f"{os.path.abspath(p(run, 'cfg'))}:/cfg:ro", BASE, "/cfg/relay", *relay_args]).stdout.strip()


def wait_ready(t0):
    """Seconds from `t0` until /readyz answers 200, or None after 120 s."""
    while time.monotonic() - t0 < 120:
        try:
            if open_url(f"http://{API}/readyz", 1).status == 200:
                return time.monotonic() - t0
        except Exception:
            time.sleep(0.05)
    return None


def save_logs(run, kind, cid):
    sh(["docker", "logs", cid], check=False)
    with open(p(run, f"{kind}.log"), "w") as f:
        f.write(sh(["docker", "logs", cid], check=False).stderr[-4000:])
        f.write(sh(["docker", "logs", cid], check=False).stdout[-4000:])


def record(req, code, hdr, raw):
    return {"req": req, "status": code, "ctype": hdr.get("content-type"), "etag": hdr.get("etag"), "cache": hdr.get("cache-control"), "vary": hdr.get("vary"), "body": raw.decode("utf-8", "replace")}


def conditional_records(key):
    """Bulk answers with a percentage flag and a segment flag: ETag, 304 and the caching headers (members and
    non-members of the segment, a context that is no id, with and without If-None-Match)."""
    recs = []
    tags = {}
    path = "/ofrep/v1/evaluate/flags"
    for who in ("m-0001", "m-1500", "u-5", "m-0007"):
        body = {"context": {"targetingKey": who, "tier": "vip"}}
        code, hdr, raw = http("POST", path, key, body)
        tags[who] = hdr.get("etag")
        recs.append(record(["POST", path, "", body], code, hdr, raw))
    for who in tags:
        for held, label in ((tags[who], "own"), (tags["m-1500"] if who != "m-1500" else tags["m-0001"], "other"), ("*", "star"), ('W/' + (tags[who] or ""), "weak")):
            body = {"context": {"targetingKey": who, "tier": "vip"}}
            code, hdr, raw = http("POST", path, key, body, {"If-None-Match": held or ""})
            recs.append(record(["POST", path, "inm-" + label, body], code, hdr, raw))
    # no cross-caller 304: the member's tag never answers 304 for the non-member's context
    mt, nt = tags["m-0001"], tags["m-1500"]
    code, _, _ = http("POST", path, key, {"context": {"targetingKey": "m-1500", "tier": "vip"}}, {"If-None-Match": mt or ""})
    recs.append({"req": ["POST", "cross", "tags-differ", {}], "status": code, "ctype": None, "etag": "differ" if mt != nt else "same", "cache": None, "vary": None, "body": ""})
    return recs


def write_equality(run, kind, keys):
    recs = []
    for method, path, key, body in sample_requests(keys):
        code, hdr, raw = http(method, path, key, body)
        recs.append(record([method, path, key[:0], body], code, hdr, raw))
    for i in (3, 42, 77):
        recs.extend(conditional_records(keys[i]))
    with open(p(run, f"{kind}.equality.json"), "w") as f:
        json.dump(recs, f)


def read_jsonl(path):
    with open(path) as f:
        return [json.loads(line) for line in f]


def write_plan(run, kind, keys, name, rows, with_etag=False, count=None):
    """rows rotate over all keys; the plan file holds one request per line"""
    path = p(run, f"plan-{kind}-{name}.jsonl")
    with open(path, "w") as f:
        for i in range(count or len(rows)):
            key, body = keys[i % len(keys)], rows[i % len(rows)]
            item = {"key": key, "body": json.dumps(body)}
            if with_etag:
                item["etag"] = http("POST", "/ofrep/v1/evaluate/flags", key, body)[1].get("etag", "")
            f.write(json.dumps(item) + "\n")
    return path


def build_cases(run, kind, keys):
    base = f"http://{API}/ofrep/v1/evaluate"
    plain = read_jsonl(p(run, "body-plain.jsonl"))
    seg = read_jsonl(p(run, "body-segment.jsonl"))

    def plan(*args, **kw):
        return write_plan(run, kind, keys, *args, **kw)

    return {
        "a_single_plain": (base + "/flags/flag-00", plan("a", plain)),
        "b_single_targeting": (base + "/flags/flag-16", plan("b", plain)),
        "c_single_segment": (base + "/flags/flag-19", plan("c", seg)),
        "d_bulk_20": (base + "/flags", plan("d", seg)),
        "e_bulk_304": (base + "/flags", plan("e", seg, with_etag=True, count=200)),
    }


def sampled_peak(cid, peak):
    try:
        return max(peak, stats(cid)[0])
    except (subprocess.CalledProcessError, OSError, ValueError, KeyError) as e:
        print(f"memory sample skipped: {e}", file=sys.stderr)
        return peak


def measure_case(url, planfile, vk, cid, peak):
    run_load(url, planfile, WARM_S, 1)
    before = vk_calls(vk)
    la0 = loadavg()
    pr = subprocess.Popen([LOADGEN, url, planfile, str(CONC), "0", RUN_S_N],
                          stdout=subprocess.PIPE, text=True)
    while pr.poll() is None:
        peak = sampled_peak(cid, peak)
        time.sleep(1.5)
    res = json.loads(pr.stdout.read())
    res["errors"] = {}
    after = vk_calls(vk)
    res["valkey_calls"] = {k: after.get(k, 0) - before.get(k, 0) for k in after if after.get(k, 0) != before.get(k, 0)}
    res["load_before"], res["load_after"] = la0, loadavg()
    return res, peak


def measure_cases(cases, kind, vk, cid):
    results = {}
    peak = 0.0
    for cname, (url, planfile) in cases.items():
        res, peak = measure_case(url, planfile, vk, cid, peak)
        results[cname] = res
        print(kind, cname, round(res["rps"]), "rps", res["codes"], res["errors"], flush=True)
    return results, peak


def measure_idle(cid, peak, out):
    mem, cpu = stats(cid)
    time.sleep(3)
    mem, cpu = stats(cid)
    out["idle_after_load_mib"], out["idle_after_load_cpu_pct"], out["peak_mib"] = mem, cpu, max(peak, mem)
    out["oom"] = sh(["docker", "inspect", "-f", "{{.State.OOMKilled}}", cid]).stdout.strip()


def relay(run, kind, binary):
    st = load_state(run)
    keys = open(p(run, "keys.txt")).read().split()
    out = {"kind": kind, "binary_bytes": os.path.getsize(binary)}
    write_config(run, st, kind, binary)
    cid = None
    try:
        out["load_start"] = loadavg()
        t0 = time.monotonic()
        cid = start_container(run, kind)
        ready = wait_ready(t0)
        out["ready_s"] = ready
        save_logs(run, kind, cid)
        if ready is None:
            out["error"] = "not ready in 120 s"
            return finish(run, kind, out)
        write_equality(run, kind, keys)
        out["cases"], peak = measure_cases(build_cases(run, kind, keys), kind, st["ids"]["vk"], cid)
        measure_idle(cid, peak, out)
        # S3 change to new answer
        out["s3_change_s"] = s3_change(run, st, kind, keys)
        out["load_end"] = loadavg()
        return finish(run, kind, out)
    finally:
        if cid:
            sh(["docker", "rm", "-f", cid], check=False)


def s3_change(run, st, kind, keys):
    cred = open(p(run, "cred")).read()
    env = {
        **os.environ,
        "AWS_ACCESS_KEY_ID": cred,
        "AWS_SECRET_ACCESS_KEY": cred,
        "AWS_DEFAULT_REGION": "us-east-1",
    }
    n = name(5)
    path = p(run, "data/flags", f"f{n}.yaml")
    text = open(path).read()
    changed = text.replace("flag-00:\n  variations: {enabled: true, disabled: false}\n  defaultRule: {name: default, variation: enabled}",
                           "flag-00:\n  variations: {enabled: true, disabled: false}\n  defaultRule: {name: default, variation: disabled}")
    tmp = p(run, "changed.yaml")
    open(tmp, "w").write(changed)
    sh(["aws", "--endpoint-url", st["endpoint"], "s3", "cp", tmp, f"s3://{BUCKET}/flags/f{n}.yaml", "--only-show-errors"], env=env)
    t0 = time.monotonic()
    got = None
    while time.monotonic() - t0 < 90:
        code, _, raw = http("POST", "/ofrep/v1/evaluate/flags/flag-00", keys[5], {"context": {"targetingKey": "x"}})
        if code == 200 and json.loads(raw).get("value") is False:
            got = time.monotonic() - t0
            break
        time.sleep(0.25)
    sh(["aws", "--endpoint-url", st["endpoint"], "s3", "cp", path, f"s3://{BUCKET}/flags/f{n}.yaml", "--only-show-errors"], env=env)
    return got


def finish(run, kind, out):
    with open(p(run, f"{kind}.json"), "w") as f:
        json.dump(out, f, indent=1)
    return out


# ---------------------------------------------------------------- report
def report(run):
    go, rs = json.load(open(p(run, "go.json"))), json.load(open(p(run, "rust.json")))
    ge, re_ = json.load(open(p(run, "go.equality.json"))), json.load(open(p(run, "rust.equality.json")))
    same_status = same_json = same_raw = same_hdr = 0
    diffs = []
    for a, b in zip(ge, re_):
        ok_s = a["status"] == b["status"]
        try:
            ok_j = json.loads(a["body"]) == json.loads(b["body"])
        except Exception:
            ok_j = a["body"] == b["body"]
        same_status += ok_s
        same_json += ok_j and ok_s
        same_raw += a["body"] == b["body"] and ok_s
        ok_h = a.get("etag") == b.get("etag") and a.get("cache") == b.get("cache") and a.get("vary") == b.get("vary")
        same_hdr += ok_h
        if not ok_h:
            diffs.append((a["req"], a["status"], b["status"], f'etag {a.get("etag")} cache {a.get("cache")}', f'etag {b.get("etag")} cache {b.get("cache")}'))
        if not (ok_s and ok_j):
            diffs.append((a["req"], a["status"], b["status"], a["body"][:300], b["body"][:300]))
    L = []
    L.append(f"# semaffore (Rust) vs semaphore (Go), HTTP-only OFREP, pod limits {CPUS} CPU / {MEM}\n")
    L.append(f"Equality: {len(ge)} requests; status equal {same_status}; status and JSON body equal {same_json}; byte-identical bodies {same_raw}; ETag, Cache-Control and Vary equal {same_hdr}.\n")
    for d in diffs[:10]:
        L.append(f"- DIFF {d[0][1]} {d[0][3]}: go {d[1]} `{d[3]}` / rust {d[2]} `{d[4]}`")
    L.append("\n| case | Go rps | Go p50 ms | Go p99 ms | Rust rps | Rust p50 ms | Rust p99 ms | rps ratio (R/G) | p99 ratio (R/G) | Go codes/errors | Rust codes/errors |")
    L.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for c in go["cases"]:
        g, r = go["cases"][c], rs["cases"][c]
        L.append(f"| {c} | {g['rps']:.0f} | {g['p50_ms']:.2f} | {g['p99_ms']:.2f} | {r['rps']:.0f} | {r['p50_ms']:.2f} | {r['p99_ms']:.2f} | "
                 f"{r['rps']/g['rps']:.2f} | {r['p99_ms']/max(g['p99_ms'],1e-9):.2f} | {g['codes']} {g['errors']} | {r['codes']} {r['errors']} |")
    L.append("\n| metric | Go | Rust | ratio (R/G) |\n|---|---|---|---|")
    for label, k in (("start to /readyz (s)", "ready_s"), ("idle after load RSS (MiB, docker stats)", "idle_after_load_mib"),
                     ("peak RSS during load (MiB)", "peak_mib"), ("idle after load CPU (%)", "idle_after_load_cpu_pct"),
                     ("binary size (bytes)", "binary_bytes"), ("S3 change to new answer (s, poll 30 s)", "s3_change_s")):
        g, r = go.get(k), rs.get(k)
        ratio = f"{r/g:.2f}" if g and r else "-"
        L.append(f"| {label} | {g and round(g,2)} | {r and round(r,2)} | {ratio} |")
    L.append(f"\nOOMKilled: Go {go.get('oom')}, Rust {rs.get('oom')}. Load average (1 min) at start/end: Go {go.get('load_start')}/{go.get('load_end')}, Rust {rs.get('load_start')}/{rs.get('load_end')}.")
    L.append("\nValkey commands during each measured window (INFO commandstats delta):")
    for c in go["cases"]:
        L.append(f"- {c}: Go {go['cases'][c]['valkey_calls']}, Rust {rs['cases'][c]['valkey_calls']}")
    L.append("\nLoad average (1 min) before each case: " + "; ".join(f"{c}: Go {go['cases'][c]['load_before']} Rust {rs['cases'][c]['load_before']}" for c in go["cases"]))
    L.append("Usage export, tracing and metrics are off on Go and absent in semaffore. One run, no tuning.")
    with open(p(run, "result.md"), "w") as f:
        f.write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    a = sys.argv
    {"gen": lambda: gen(a[2]), "up": lambda: up(a[2]), "down": lambda: down(a[2]),
     "relay": lambda: print(json.dumps(relay(a[2], a[3], a[4]), indent=1)), "report": lambda: report(a[2])}[a[1]]()
