#!/usr/bin/env python3
"""Before/after measurements of two semaffore builds on one Linux machine, with no CPU or memory limit.

    python3 proving.py request RUN BEFORE AFTER   # request path: single, targeting, segment, refused, bulk
    python3 proving.py public  RUN BEFORE AFTER   # bulk over several public flag sets, delayed segment store
    python3 proving.py cluster RUN BEFORE AFTER   # bulk of cache misses on a three node Valkey cluster

Data set, containers and the load generator are those of compare.py. The relay runs natively; its CPU time is
utime+stime of /proc/<pid>/stat around a fixed number of requests. Builds run interleaved: A, B, A, B.
"""
import asyncio
import http.client
import json
import os
import re
import shutil
import subprocess
import sys
import time
import uuid

import compare as c

CONC = 32
ROUNDS = 2
PUBLIC_SETS = 8
DELAY = 0.005            # seconds added to every client-to-store segment of the delayed connection
PROXY_PORT = 16390
CLUSTER_PORTS = (17000, 17001, 17002)
CLUSTER_SEGMENTS = 16
LRU = "lru: {ttl: 30s, negativeTtl: 5s, maxEntries: 10000, shards: 16, hold: false}"
TICK = os.sysconf("SC_CLK_TCK")


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


def segment_file(names):
    rows = "".join(f"  - {{name: {n}, connection: v, mode: lookup, layout: set, {LRU}}}\n" for n in names)
    return f"apiVersion: semaphore/v1\nkind: Segments\nsegments:\n{rows}"


def cpu_seconds(pid):
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / TICK


def rss_mib(pid):
    with open(f"/proc/{pid}/status") as f:
        text = f.read()
    return {k: int(re.search(rf"{k}:\s+(\d+)", text).group(1)) / 1024 for k in ("VmRSS", "VmHWM")}


class Relay:
    def __init__(self, run, binary, config="cfg/bootstrap.yaml"):
        self.run, self.binary, self.config = run, binary, config

    def __enter__(self):
        env = {"PATH": os.environ["PATH"], "SEMAPHORE_CONFIG": c.p(self.run, self.config)}
        self.log = open(c.p(self.run, "relay.log"), "w")
        self.proc = subprocess.Popen([self.binary], env=env, stdout=self.log, stderr=self.log)
        if c.wait_ready(time.monotonic()) is None:
            self.__exit__()
            raise SystemExit("relay not ready")
        return self.proc.pid

    def __exit__(self, *_):
        self.proc.terminate()
        self.proc.wait(30)
        self.log.close()


def configure(run, valkey):
    st = c.load_state(run)
    text = open(c.p(run, "bootstrap.tmpl.yaml")).read().replace("ENDPOINT", st["endpoint"])
    text = text.replace("/cfg/cred", os.path.abspath(c.p(run, "cred")))
    text = re.sub(r"  v: \{type: valkey.*\}\n", f"  v: {{type: valkey, addresses: {json.dumps(valkey)}}}\n", text)
    write(c.p(run, "cfg/bootstrap.yaml"), text)


def upload(run):
    cred = open(c.p(run, "cred")).read()
    env = {
        **os.environ,
        "AWS_ACCESS_KEY_ID": cred,
        "AWS_SECRET_ACCESS_KEY": cred,
        "AWS_DEFAULT_REGION": "us-east-1",
    }
    c.sh(["aws", "--endpoint-url", c.load_state(run)["endpoint"], "s3", "sync", c.p(run, "data"),
          f"s3://{c.BUCKET}", "--delete", "--only-show-errors"], env=env)


def load(url, plan, requests):
    out = c.sh([c.LOADGEN, url, plan, str(CONC), "0", "300", str(requests)]).stdout
    return json.loads(out)


def measured(pid, url, plan, warm_plan, warm, requests):
    load(url, warm_plan, warm)
    before = cpu_seconds(pid)
    res = load(url, plan, requests)
    used = cpu_seconds(pid) - before
    res.update(cpu_s=round(used, 2), cpu_us_per_request=round(used / res["requests"] * 1e6, 2), **rss_mib(pid))
    return res


def emit(out, **row):
    row["load1"] = c.loadavg()
    out.write(json.dumps(row) + "\n")
    out.flush()
    print(json.dumps(row), flush=True)


def builds(before, after):
    for round_ in range(1, ROUNDS + 1):
        yield round_, "before", before
        yield round_, "after", after


# ---------------------------------------------------------------- request path
def request(run, before, after, out):
    keys = open(c.p(run, "keys.txt")).read().split()
    for i in range(c.SETS):
        write(c.p(run, f"data/segs/g{c.name(i)}.yaml"), segment_file([f"seg-{c.name(i)}"]))
    upload(run)
    configure(run, [f"127.0.0.1:{c.VK_PORT}"])
    # the same relay with eight contextEnrichment entries, which no rule reads: what carrying them costs
    entries = "".join(f"    enriched{i}: value-{i}\n" for i in range(8))
    write(c.p(run, "cfg/enriched.yaml"),
          open(c.p(run, "cfg/bootstrap.yaml")).read() + "evaluation:\n  contextEnrichment:\n" + entries)
    base = f"http://{c.API}/ofrep/v1/evaluate/flags"
    plain = c.read_jsonl(c.p(run, "body-plain.jsonl"))
    seg = c.read_jsonl(c.p(run, "body-segment.jsonl"))
    plan = lambda n, rows, k=keys: c.write_plan(run, "req", k, n, rows)
    cases = [("single_plain", base + "/flag-00", plan("plain", seg), 300000),
             ("single_segment_term", base + "/flag-19", plan("seg", seg), 300000),
             ("single_targeting", base + "/flag-16", plan("tgt", plain), 300000),
             ("single_percentage", base + "/flag-18", plan("pct", plain), 300000),
             ("refused_401", base + "/flag-00", plan("bad", plain, [str(uuid.uuid4())]), 300000),   # a key no set has
             ("bulk_20", base, plan("bulk", seg), 100000)]
    enriched = [("single_enrichment", base + "/flag-00", plan("enriched", seg), 300000)]
    # PROVING_CASES: a comma-separated list of the cases to run; every case when unset
    wanted = [name for name in os.environ.get("PROVING_CASES", "").split(",") if name]
    for round_, label, binary in builds(before, after):
        for config, group in (("cfg/bootstrap.yaml", cases), ("cfg/enriched.yaml", enriched)):
            chosen = [case for case in group if not wanted or case[0] in wanted]
            if not chosen:
                continue
            with Relay(run, binary, config) as pid:
                for case, url, path, n in chosen:
                    res = measured(pid, url, path, path, 30000, n)
                    emit(out, case=case, round=round_, build=label, **res)


# ---------------------------------------------------------------- several public flag sets
async def pipe(reader, writer, delay):
    queue = asyncio.Queue()

    async def send():
        while True:
            due, data = await queue.get()
            if data is None:
                break
            await asyncio.sleep(max(0.0, due - time.monotonic()))
            writer.write(data)
            await writer.drain()
        writer.close()

    task = asyncio.create_task(send())
    while data := await reader.read(65536):
        queue.put_nowait((time.monotonic() + delay, data))
    queue.put_nowait((0.0, None))
    await task


async def proxy():
    async def client(reader, writer):
        up_reader, up_writer = await asyncio.open_connection("127.0.0.1", c.VK_PORT)
        await asyncio.gather(pipe(reader, up_writer, DELAY), pipe(up_reader, writer, 0.0), return_exceptions=True)

    server = await asyncio.start_server(client, "127.0.0.1", PROXY_PORT)
    async with server:
        await server.serve_forever()


def bulks(count, tag):
    conn = http.client.HTTPConnection(*c.API.split(":"), timeout=30)
    times, flags = [], set()
    for i in range(count):
        body = json.dumps({"context": {"targetingKey": f"{tag}-{i}"}})
        t0 = time.perf_counter()
        conn.request("POST", "/ofrep/v1/evaluate/flags", body, {"Content-Type": "application/json"})
        response = conn.getresponse()
        data = response.read()
        times.append((time.perf_counter() - t0) * 1000)
        got = json.loads(data).get("flags", [])
        errors = sum(1 for f in got if "errorCode" in f)
        flags.add((response.status, len(got), errors))
    conn.close()
    times.sort()
    pick = lambda q: round(times[int((len(times) - 1) * q)], 2)
    return {"requests": count, "p50_ms": pick(0.5), "p99_ms": pick(0.99), "mean_ms": round(sum(times) / count, 2),
            "status_flags_errors": sorted(flags)}


def public(run, before, after, out):
    shutil.rmtree(c.p(run, "data"), ignore_errors=True)
    for i in range(PUBLIC_SETS):
        write(c.p(run, f"data/sets/p{i}.yaml"),
              f"public: true\nflags:\n  - key: flags/p{i}.yaml\nsegments:\n  - key: segs/p{i}.yaml\n")
        write(c.p(run, f"data/flags/p{i}.yaml"),
              f"p{i}-flag:\n  variations: {{enabled: true, disabled: false}}\n  targeting:\n"
              f"    - {{name: beta, query: 'targetingKey in segment(\"seg-p{i}\")', variation: enabled}}\n"
              "  defaultRule: {name: default, variation: disabled}\n")
        write(c.p(run, f"data/segs/p{i}.yaml"), segment_file([f"seg-p{i}"]))
    upload(run)
    configure(run, [f"127.0.0.1:{PROXY_PORT}"])
    delayed = subprocess.Popen([sys.executable, os.path.abspath(__file__), "proxy"])
    try:
        time.sleep(0.5)
        vk = c.load_state(run)["ids"]["vk"]
        for round_, label, binary in builds(before, after):
            with Relay(run, binary) as pid:
                bulks(50, f"warm-{round_}-{label}")
                calls, used = c.vk_calls(vk), cpu_seconds(pid)
                res = bulks(1000, f"id-{round_}-{label}")
                used = cpu_seconds(pid) - used
                now = c.vk_calls(vk)
                res["store_calls"] = {k: now[k] - calls.get(k, 0) for k in now if k != "info" and now[k] != calls.get(k, 0)}
                emit(out, case="bulk_8_public_sets", round=round_, build=label,
                     cpu_us_per_request=round(used / 1000 * 1e6), **res)
    finally:
        delayed.terminate()
        delayed.wait(10)


# ---------------------------------------------------------------- three node cluster
def node(cid, port, *args):
    return c.sh(["docker", "exec", cid, "valkey-cli", "-p", str(port), *args]).stdout


def node_counters(ids):
    totals = []
    for cid, port in zip(ids, CLUSTER_PORTS):
        text = node(cid, port, "INFO", "stats") + node(cid, port, "INFO", "commandstats")
        row = {k: int(re.search(rf"^{k}:(\d+)", text, re.M).group(1))
               for k in ("total_reads_processed", "total_net_input_bytes")}
        for command in ("sismember", "smismember"):
            found = re.search(rf"cmdstat_{command}:calls=(\d+)", text)
            if found:
                row[command] = int(found.group(1))
        totals.append(row)
    return totals


def cluster(run, before, after, out):
    st = c.load_state(run)
    for port in CLUSTER_PORTS:
        c.start(run, st, f"c{port}", ["--network", "host", c.IMAGE_VK, "--port", str(port), "--save", "",
                                      "--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf",
                                      "--cluster-announce-ip", "127.0.0.1", "--bind", "127.0.0.1"])
    ids = [st["ids"][f"c{port}"] for port in CLUSTER_PORTS]
    time.sleep(1)
    addresses = [f"127.0.0.1:{port}" for port in CLUSTER_PORTS]
    node(ids[0], CLUSTER_PORTS[0], "--cluster", "create", *addresses, "--cluster-replicas", "0", "--cluster-yes")
    for _ in range(100):
        if all("cluster_state:ok" in node(i, p, "CLUSTER", "INFO") for i, p in zip(ids, CLUSTER_PORTS)):
            break
        time.sleep(0.2)
    else:
        raise SystemExit("cluster not ready")
    names = [f"seg-c{i:02d}" for i in range(CLUSTER_SEGMENTS)]
    for name in names:
        node(ids[0], CLUSTER_PORTS[0], "-c", "SADD", f"semaphore:segment:{{{name}}}", "member")
    key = open(c.p(run, "keys.txt")).read().split()[0]
    shutil.rmtree(c.p(run, "data"), ignore_errors=True)
    write(c.p(run, "data/sets/c.yaml"), f"apiKeys: [{key}]\nflags:\n  - key: flags/c.yaml\nsegments:\n  - key: segs/c.yaml\n")
    write(c.p(run, "data/flags/c.yaml"), "".join(
        f"flag-{n}:\n  variations: {{enabled: true, disabled: false}}\n  targeting:\n"
        f"    - {{name: beta, query: 'targetingKey in segment(\"{n}\")', variation: enabled}}\n"
        "  defaultRule: {name: default, variation: disabled}\n" for n in names))
    write(c.p(run, "data/segs/c.yaml"), segment_file(names))
    upload(run)
    configure(run, addresses)

    def plan(tag, count):
        rows = [{"context": {"targetingKey": f"{tag}-{i}"}} for i in range(count)]
        return c.write_plan(run, "cl", [key], tag, rows)

    url = f"http://{c.API}/ofrep/v1/evaluate/flags"
    count, warm = 60000, 5000
    measured_plan, warm_plan = plan("id", count), plan("warm", warm)
    for round_, label, binary in builds(before, after):
        with Relay(run, binary) as pid:
            load(url, warm_plan, warm)
            counters, used = node_counters(ids), cpu_seconds(pid)
            res = load(url, measured_plan, count)
            used = cpu_seconds(pid) - used
            now = node_counters(ids)
            res.update(cpu_s=round(used, 2), cpu_us_per_request=round(used / res["requests"] * 1e6, 2), **rss_mib(pid))
            res["nodes"] = [{k: n[k] - o.get(k, 0) for k in n} for n, o in zip(now, counters)]
            emit(out, case="bulk_16_misses_cluster", round=round_, build=label, **res)


def main():
    if sys.argv[1:] == ["proxy"]:
        asyncio.run(proxy())
        return
    mode, run, before, after = sys.argv[1:5]
    run_case = {"request": request, "public": public, "cluster": cluster}[mode]
    c.gen(run)
    try:
        c.up(run)
        with open(c.p(run, f"{mode}.jsonl"), "a") as out:
            run_case(run, os.path.abspath(before), os.path.abspath(after), out)
    finally:
        c.down(run)


if __name__ == "__main__":
    main()
