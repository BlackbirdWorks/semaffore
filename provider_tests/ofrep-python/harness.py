"""Helper of the Python OFREP provider suite: the relay (the real binary, a file store), and the readers of the
language neutral files. Port of semaphore's ofrep-scenarios/py/harness.py; it mirrors ../js/harness.js."""

import base64
import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

PROVIDER_TESTS_DIR = Path(__file__).resolve().parent.parent
SCENARIOS_DIR = PROVIDER_TESTS_DIR / "ofrep-scenarios"
# RELAY_BIN, else the debug binary of this repository
RELAY_BIN = os.environ.get("RELAY_BIN") or str(PROVIDER_TESTS_DIR.parent / "target" / "debug" / "semaffore")

# the public test key of the scenario files, which hold PLACEHOLDER in its place
API_KEY = base64.b64decode("YXV0aG9yaXplZF90b2tlbg==").decode()
PLACEHOLDER = "__SCENARIO_API_KEY__"
# what the relay logs when a listener cannot bind because the port is in use
PORT_TAKEN = "Address already in use"
READY_TIMEOUT_S = 20
POLL_S = 0.05
START_ATTEMPTS = 3
STOP_TIMEOUT_S = 10

SCENARIO_FIELDS = {
    "name", "flag", "context", "status", "body", "bulk", "absent", "metadata", "absentMetadata", "source", "basis",
}


class RelayExited(Exception):
    """The relay process ended before it was ready."""


def checked_scenarios():
    """The scenarios of scenarios.json; a field this runner does not know is an error."""
    scenarios = json.loads((SCENARIOS_DIR / "scenarios.json").read_text())["scenarios"]
    for scenario in scenarios:
        unknown = set(scenario) - SCENARIO_FIELDS
        if unknown:
            raise ValueError(f"scenario {scenario['name']}: unknown field {sorted(unknown)}")
    return scenarios


def _free_port():
    with socket.socket() as sock:
        # no host: the relay listens on every address, so the port must be free on every one
        sock.bind(("", 0))
        return sock.getsockname()[1]


def _copy_store(directory):
    """One generation: the fixture store, committed under ../store (the flags of flags.yaml served to API_KEY)."""
    shutil.copytree(SCENARIOS_DIR / "store", directory)
    flag_set = directory / "flagsets" / "integration.yaml"
    flag_set.write_text(flag_set.read_text().replace(PLACEHOLDER, API_KEY))


class Relay:
    """A relay process that serves flags.yaml; stop() ends it, with a kill after STOP_TIMEOUT_S."""

    def __init__(self, process, url, log, work):
        self.process = process
        self.url = url
        self._log = log
        self._work = work

    def log(self):
        return "".join(self._log)

    def stop(self):
        killed = False
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=STOP_TIMEOUT_S)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
                killed = True
        self._work.cleanup()
        if killed:
            raise RuntimeError(f"the relay at {self.url} did not exit {STOP_TIMEOUT_S} s after SIGTERM and was killed")


def _start_once():
    port = _free_port()
    ops_port = _free_port()
    work = tempfile.TemporaryDirectory(prefix="ofrep-relay-")
    store = Path(work.name) / "store"
    _copy_store(store)
    text = (PROVIDER_TESTS_DIR / "bootstrap.yaml").read_text()
    text = (
        text.replace('address: ":1031"', f'address: ":{port}"')
        .replace('address: ":2031"', f'address: ":{ops_port}"')
        .replace("path: ./openfeature/provider_tests/store", f"path: {store}")
        .replace("pollInterval: 1s", "pollInterval: 1h")
    )
    cfg = Path(work.name) / "bootstrap.yaml"
    cfg.write_text(text)
    # the relay has no command line: the variable names the file. Variables that would override the file or export
    # traces are dropped.
    env = {name: value for name, value in os.environ.items() if not name.startswith(("SEMAPHORE_", "OTEL_"))}
    env["SEMAPHORE_CONFIG"] = str(cfg)
    process = subprocess.Popen(
        [RELAY_BIN], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )
    log = []
    reader = threading.Thread(target=lambda: log.extend(process.stdout), daemon=True)
    reader.start()
    relay = Relay(process, f"http://127.0.0.1:{port}", log, work)
    deadline = time.monotonic() + READY_TIMEOUT_S
    while True:
        if process.poll() is not None:
            # the output to its end, for the reason
            reader.join(STOP_TIMEOUT_S)
            work.cleanup()
            raise RelayExited(f"relay exited ({process.returncode}): {relay.log()}")
        # /readyz (served by the ops listener) answers for this process only once it logged the addresses it listens on
        # (another process may hold the port this one failed to bind), and it is still running
        log_text = relay.log()
        listening = f'"address":":{port}"' in log_text and f'"address":":{ops_port}"' in log_text
        if listening and _ready(f"http://127.0.0.1:{ops_port}") and process.poll() is None:
            return relay
        if time.monotonic() > deadline:
            process.kill()
            process.wait()
            work.cleanup()
            raise TimeoutError(f"relay at {relay.url} not ready: {relay.log()}")
        time.sleep(POLL_S)


def _ready(url):
    import urllib.error
    import urllib.request

    try:
        with urllib.request.urlopen(f"{url}/readyz", timeout=2) as res:
            return res.status == 200
    except (urllib.error.URLError, OSError):
        return False


def start_fixture_relay():
    """Start the relay on a free port, serving flags.yaml to API_KEY."""
    last = None
    for _ in range(START_ATTEMPTS):
        try:
            return _start_once()
        except RelayExited as err:
            # only a port taken between the probe and the bind is worth another start
            if PORT_TAKEN not in str(err):
                raise
            last = err
    raise last
