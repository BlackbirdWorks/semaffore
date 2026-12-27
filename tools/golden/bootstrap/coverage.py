#!/usr/bin/env python3
"""Lists the key paths the bootstrap reader accepts (read from the typed structs of
crates/semaffore-config/src/: bootstrap.rs, bootstrap/, connection.rs and connection/) and the ones the base document of the differential lacks.

A key written in the base document or in tools/golden/bootstrap/extra_rows.json counts as covered. A secret is covered
where its path is present; the forms fromEnv, fromEnvB64 and fromFile must each appear somewhere.
Exit status 1 when a key is missing.
"""
import json
import re
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[3]
reader = root / "crates/semaffore-config/src/bootstrap"
connections = reader.with_name("connection")
files = [
    reader.with_suffix(".rs"),
    *sorted(reader.glob("*.rs")),
    connections.with_suffix(".rs"),
    *sorted(connections.glob("*.rs")),
]
src = "\n".join(f.read_text() for f in files)
base = json.loads((root / "crates/semaffore-config/tests/golden/bootstrap_base.json").read_text())

structs = {}
for m in re.finditer(r"pub struct (\w+) \{(.*?)\n\}", src, re.S):
    fields = []
    pending_rename = None
    skipped = False
    for line in m.group(2).splitlines():
        line = line.strip()
        # a field that serde never reads is no key of the file
        if line == "#[serde(skip)]":
            skipped = True
        r = re.match(r'#\[serde\(.*rename = "(\w+)"', line)
        if r:
            pending_rename = r.group(1)
        f = re.match(r"pub (\w+): (.+),$", line)
        if f and skipped:
            skipped = False
        elif f:
            name = pending_rename or re.sub(r"_(\w)", lambda x: x.group(1).upper(), f.group(1))
            fields.append((name, f.group(2)))
            pending_rename = None
    structs[m.group(1)] = fields

SECRET_FORMS = ["fromEnv", "fromEnvB64", "fromFile"]


def inner(ty):
    ty = ty.strip()
    while True:
        m = re.match(r"(Option|Vec|Box)<(.+)>$", ty)
        if not m:
            break
        ty = m.group(2)
    return ty


def accepted(ty, path, out, secrets):
    kind = ty.strip()
    seq = False
    while True:
        m = re.match(r"(Option|Vec|Box)<(.+)>$", kind)
        if not m:
            break
        seq |= m.group(1) == "Vec"
        kind = m.group(2)
    if seq:
        path = path + "[]"
    mp = re.match(r"BTreeMap<String, (\w+)>$", kind)
    if mp:
        out.add(path)
        if mp.group(1) in structs or mp.group(1) == "Connection":
            accepted(mp.group(1), path + ".*", out, secrets)
        return
    out.add(path)
    if kind == "Secret" or kind == "AdminKey":
        secrets.add(path)
        return
    if kind == "Connection":
        for variant in ("FileConnection", "S3Connection", "ValkeyConnection"):
            for name, fty in structs[variant]:
                accepted(fty, f"{path}.{name}", out, secrets)
        out.add(f"{path}.type")
        return
    if kind in structs:
        for name, fty in structs[kind]:
            accepted(fty, f"{path}.{name}", out, secrets)


readable, secrets = set(), set()
for name, ty in structs["Bootstrap"]:
    accepted(ty, name, readable, secrets)

present = set()


def walk(node, path):
    if isinstance(node, dict):
        for k, v in node.items():
            p = f"{path}.{k}" if path else k
            if path in ("connections", "exporters"):
                p = f"{path}.*"
                present.add(p)
                walk(v, p)
                continue
            present.add(p)
            walk(v, p)
    elif isinstance(node, list):
        present.add(path + "[]")
        for v in node:
            walk(v, path + "[]")


walk(base, "")
for extra in json.loads((root / "tools/golden/bootstrap/extra_rows.json").read_text()):
    steps = ["*" if i == 1 and extra["path"][0] in ("connections", "exporters") else k for i, k in enumerate(extra["path"])]
    prefix = "".join("[]" if isinstance(k, int) else "." + k for k in steps)
    walk(extra["value"], prefix.lstrip("."))
    present.add(prefix.lstrip("."))
forms = {k for p in present for k in SECRET_FORMS if p.endswith("." + k)}
free = {"connections.*.client", "evaluation.contextEnrichment"}
# keys the reader refuses as NotSupported or ignores without reading them
refused = (
    "notifiers", "flagSets.eventAccelerator", "server.streams", "server.ofrepEventStream",
    "server.validateFlags", "server.collector",
    "connections.*.sentinel", "server.inProcessEvaluation", "server.ops", "observability.tracing.spanAttributes",
    "server.unixSocketPath", "server.unixSocketMode",
)
present_secret_roots = {p.rsplit(".", 1)[0] for p in present if p.rsplit(".", 1)[-1] in SECRET_FORMS}
missing = sorted(
    p for p in readable
    if p not in present
    and not any(p.startswith(f + ".") for f in free)
    and not (p in secrets and p in present_secret_roots)
    and not p.endswith(".type")
    and not any(p == r or p.startswith(r + ".") for r in refused)
)
missing += [f"<secret form {f}>" for f in SECRET_FORMS if f not in forms]
print(f"readable: {len(readable)}, in the base document: {len(readable) - len(missing)}, missing: {len(missing)}")
for p in missing:
    print("  missing:", p)
sys.exit(1 if missing else 0)
