#!/usr/bin/env python3
"""Cache directories written by a built Go relay of semaphore.

usage: cache.py <go-relay-binary> <work-dir> <fixtures-dir> <out-dir>

Writes `<out-dir>/cache-go` and `<out-dir>/cache-go-sets/{two,removed,empty}` as those of
`crates/semaffore/tests/fixtures` (see the README of `cache-go-sets`). A directory that differs from its recorded one
only in what changes by run (the times and the generation of the manifest, and the etag and digest over them) is written
as the recorded one, so that only a real difference shows.
"""
import base64, json, os, shutil, signal, socket, subprocess, sys, time

# test keys, base64
KEYS = {"a": "a2V5LWFhYQ==", "b": "a2V5LWJiYg=="}


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


def manifest(directory):
    with open(os.path.join(directory, "snapshot.json")) as f:
        return base64.b64decode(json.load(f)["snapshot"]).decode()


def run(relay, site, count, change=None, after=None):
    """Start the relay on `site`, wait for a saved state of `count` objects, apply `change` and wait for `after`."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    write(site + "/bootstrap.yaml",
          f"version: 2\nconnections:\n  control: {{type: file, path: {site}/files}}\nflagSets:\n  jitter: 0\n"
          "  pollInterval: 1s\n  sources:\n    - {connection: control, prefix: flagsets/}\n"
          f"cacheDir: {site}/cache\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n")
    with open(site + "/relay.log", "a") as log:
        proc = subprocess.Popen([relay, "--config", site + "/bootstrap.yaml"], stdout=log, stderr=log)

    def saved(objects):
        end = time.monotonic() + 60
        while time.monotonic() < end and proc.poll() is None:
            try:
                if manifest(site + "/cache").count("\n  - name: ") == objects:
                    return
            except (OSError, ValueError):
                pass
            time.sleep(0.05)
        sys.exit(f"cache: no saved state of {objects} objects; see {site}/relay.log")

    try:
        saved(count)
        if change:
            change()
            saved(after)
    finally:
        proc.send_signal(signal.SIGTERM)
        proc.wait(30)


def comparable(directory):
    """What two runs share: the version, the objects and the manifest without its times and generation."""
    with open(os.path.join(directory, "VERSION")) as f:
        version = f.read()
    objects = {}
    folder = os.path.join(directory, "objects")
    if os.path.isdir(folder):
        for name in os.listdir(folder):
            with open(os.path.join(folder, name), "rb") as f:
                objects[name] = f.read()
    with open(os.path.join(directory, "snapshot.json")) as f:
        snapshot = json.load(f)
    lines = [line for line in manifest(directory).split("\n")
             if not line.strip().startswith(("generation:", "createdAt:", "modified:"))]
    return version, objects, sorted(snapshot), snapshot["version"], snapshot["objects"], lines


def emit(site, recorded, out, encode):
    """Writes the cache of `site` to `out`, or `recorded` itself when the two do not differ."""
    raw = site + "/cache"
    new = site + "/new"
    os.makedirs(new)
    for name in ("VERSION", "snapshot.json"):
        shutil.copy(os.path.join(raw, name), new)
    wanted = [line.split("value: ")[1].strip().strip('"') for line in manifest(raw).split("\n") if "value: " in line]
    for name in wanted:
        os.makedirs(new + "/objects", exist_ok=True)
        with open(f"{raw}/objects/{name}", "rb") as f:
            data = f.read()
        with open(f"{new}/objects/{name}" + (".b64" if encode else ""), "wb") as f:
            f.write(base64.b64encode(data) + b"\n" if encode else data)

    def read(directory):
        version, objects, *rest = comparable(directory)
        if encode:
            objects = {name: base64.b64decode(data) for name, data in objects.items()}
        return version, objects, *rest

    shutil.copytree(recorded if read(recorded) == read(new) else new, out)


def main(binary, work, fixtures, out):
    shutil.rmtree(work, ignore_errors=True)
    one = work + "/one"
    write(one + "/files/f.yaml", "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n")
    write(one + "/files/flagsets/s.yaml", "public: true\nflags:\n  - key: f.yaml\n")
    run(binary, one, 2)
    emit(one, fixtures + "/cache-go", out + "/cache-go", False)
    for name in ("two", "removed", "empty"):
        site = f"{work}/{name}"
        write(site + "/files/f.yaml", "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n")
        for flag_set, key in KEYS.items():
            write(f"{site}/files/flagsets/{flag_set}.yaml",
                  f"apiKeys: [{base64.b64decode(key).decode()}]\nflags:\n  - key: f.yaml\n")
        if name == "two":
            run(binary, site, 3)
        elif name == "removed":
            run(binary, site, 3, lambda site=site: os.remove(site + "/files/flagsets/a.yaml"), 2)
        else:
            run(binary, site, 3)
            for flag_set in KEYS:
                os.remove(f"{site}/files/flagsets/{flag_set}.yaml")
            run(binary, site, 0)
        emit(site, f"{fixtures}/cache-go-sets/{name}", f"{out}/cache-go-sets/{name}", True)


if __name__ == "__main__":
    main(*sys.argv[1:5])
