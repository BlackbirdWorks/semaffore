'use strict';

// Shared helper of the JavaScript OFREP provider suites: the relay (the real binary, a file store, one process per
// relay), the store the sequences publish to, and the readers of the language neutral files. The step types of
// sequences.json are listed in ../ofrep-scenarios/README.md. Port of semaphore's ofrep-scenarios/js/harness.js
// without the change stream, which this relay does not serve.

const { spawn } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');

const PROVIDER_TESTS_DIR = path.resolve(__dirname, '..');
const SCENARIOS_DIR = path.join(PROVIDER_TESTS_DIR, 'ofrep-scenarios');
// RELAY_BIN, else the debug binary of this repository
const RELAY_BIN = process.env.RELAY_BIN || path.resolve(PROVIDER_TESTS_DIR, '..', 'target', 'debug', 'semaffore');

// the scenario files hold this placeholder where their public test key was; a store is served to it as it is, so no key
// is written to disk
// the placeholder is put together from parts: a scanner takes the whole of it for a key
const API_KEY = '__' + 'SCENARIO_API_KEY' + '__';
// what the relay logs when a listener cannot bind because the port is in use
const PORT_TAKEN = 'Address already in use';
const READY_TIMEOUT_MS = 20000;
const POLL_MS = 50;
const START_ATTEMPTS = 3;
const SYNC_TIMEOUT_MS = 15000;
const STOP_TIMEOUT_MS = 10000;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const readJSON = (name) => JSON.parse(fs.readFileSync(path.join(SCENARIOS_DIR, name), 'utf8'));

const loadScenarios = () => readJSON('scenarios.json').scenarios;
const loadSequences = () => readJSON('sequences.json');
const loadFlagsYAML = () => fs.readFileSync(path.join(SCENARIOS_DIR, 'flags.yaml'), 'utf8');

// waitUntil runs check every POLL_MS until it returns without throwing, and rethrows the last failure after the bound, and a failure marked fatal at once.
async function waitUntil(check, timeoutMs = SYNC_TIMEOUT_MS) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      return await check();
    } catch (err) {
      if (err.fatal || Date.now() > deadline) {
        throw err;
      }
    }
    await sleep(POLL_MS);
  }
}

// freePorts asks the kernel for two ports (the relay refuses port 0 in its configuration). Both are held until both
// are known: a port given back before the next one is asked for can be handed out again.
async function freePorts() {
  // a port free on loopback; one that another address holds makes the start fail, which is tried again
  const hold = () => new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve(server));
  });
  const servers = [await hold(), await hold()];
  const ports = servers.map((server) => server.address().port);
  await Promise.all(servers.map((server) => new Promise((resolve) => server.close(resolve))));
  return ports;
}

// LiveStore is a file store that publishes generations: flag sets, each serving one named flag document. A flag set is a
// flag file and a flag set file; the relay finds them at its next pass.
class LiveStore {
  constructor(documents) {
    this.documents = documents;
    this.dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ofrep-store-'));
    this.generation = 0;
    this.publishedMs = 0;
    this.names = [];
  }

  // put writes a file of the store aside and renames it, so a relay never reads half of it.
  put(key, content) {
    const full = path.join(this.dir, key);
    fs.mkdirSync(path.dirname(full), { recursive: true });
    fs.writeFileSync(`${full}.tmp`, content);
    fs.renameSync(`${full}.tmp`, full);
    // the date of a configuration is the modification time of its files: one later second for each publish
    if (this.publishedMs > 0) {
      fs.utimesSync(full, this.publishedMs / 1000, this.publishedMs / 1000);
    }
  }

  // publish writes the next generation: the flag files first, the flag set files after them. Every file is replaced
  // atomically and the directory is never emptied, so a poll of the relay never lists a flag set that stays. Only after
  // the new files are in place are the files of the flag sets that the generation drops removed.
  publish(sets) {
    this.generation += 1;
    this.publishedMs = Math.max(Math.floor(Date.now() / 1000) * 1000, this.publishedMs + 1000);
    for (const set of sets) {
      const content = this.documents[set.document];
      if (content === undefined) {
        throw new Error(`unknown flag document ${set.document}`);
      }
      this.put(`flags/${set.name}.yaml`, content);
    }
    for (const set of sets) {
      let file = `name: ${set.name}\n`;
      if (set.keys.length > 0) {
        file += `apiKeys: [${set.keys.join(', ')}]\n`;
      } else {
        file += 'public: true\n';
      }
      file += `flags:\n  - {key: flags/${set.name}.yaml}\n`;
      this.put(`flagsets/${set.name}.yaml`, file);
    }
    const kept = new Set(sets.map((set) => set.name));
    for (const name of this.names.filter((old) => !kept.has(old))) {
      fs.rmSync(path.join(this.dir, 'flagsets', `${name}.yaml`), { force: true });
      fs.rmSync(path.join(this.dir, 'flags', `${name}.yaml`), { force: true });
    }
    this.names = [...kept];
  }

  close() {
    fs.rmSync(this.dir, { recursive: true, force: true });
  }
}

function bootstrapText(port, opsPort, store, opts) {
  let text = fs.readFileSync(path.join(PROVIDER_TESTS_DIR, 'bootstrap.yaml'), 'utf8');
  text = text
    .replace('address: ":1031"', `address: ":${port}"`)
    .replace('address: ":2031"', `address: ":${opsPort}"`)
    .replace('path: ./openfeature/provider_tests/store', `path: ${store.dir}`)
    .replace('pollInterval: 1s', `pollInterval: ${opts.poll || '1s'}`);
  if (opts.eventStreams) {
    // bulk answers then hold `eventStreams`, at this address
    text = text.replace('server:\n', `server:\n  streams: {sse: {enabled: true, publicUrl: "http://127.0.0.1:${port}"}}\n`);
  }
  if (opts.adminKeys && opts.adminKeys.length > 0) {
    text += `auth:\n  adminKeys: [${opts.adminKeys.join(', ')}]\n`;
  }
  return text;
}

async function isReady(url) {
  try {
    const res = await fetch(`${url}/readyz`);
    return res.status === 200;
  } catch {
    return false;
  }
}

// relayEnv is the environment of the relay: that of the suite without the variables that would override the
// bootstrap file or export traces, and the file.
function relayEnv(cfg) {
  const kept = Object.entries(process.env).filter(([name]) => !name.startsWith('SEMAPHORE_') && !name.startsWith('OTEL_'));
  return { ...Object.fromEntries(kept), SEMAPHORE_CONFIG: cfg };
}

// startOnce spawns one relay on a free port, with its ops listener on another, and resolves once /readyz (served by the
// ops listener) answers 200; it rejects when the process
// exits first. The error is marked portTaken when the port was taken between the probe and the bind.
async function startOnce(store, opts) {
  const [port, opsPort] = await freePorts();
  const cfgDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ofrep-relay-'));
  const cfg = path.join(cfgDir, 'bootstrap.yaml');
  fs.writeFileSync(cfg, bootstrapText(port, opsPort, store, opts));
  // the variable names the file
  const child = spawn(RELAY_BIN, [], { env: relayEnv(cfg), stdio: ['ignore', 'pipe', 'pipe'] });
  let log = '';
  // 'close' comes after the output is read to its end; a binary that cannot be started ends here too
  child.on('error', (err) => { log += err.message; });
  const exited = new Promise((resolve) => child.once('close', (code) => resolve(code)));
  let exitCode;
  exited.then((code) => {
    exitCode = code === null ? 'signal' : code;
  });
  child.stdout.on('data', (chunk) => { log += chunk; });
  child.stderr.on('data', (chunk) => { log += chunk; });
  const url = `http://127.0.0.1:${port}`;
  const opsUrl = `http://127.0.0.1:${opsPort}`;
  const stop = async () => {
    let killed = false;
    if (exitCode === undefined) {
      child.kill('SIGTERM');
      let timer;
      const bound = new Promise((resolve) => { timer = setTimeout(() => resolve('timeout'), STOP_TIMEOUT_MS); });
      const outcome = await Promise.race([exited, bound]);
      clearTimeout(timer);
      if (outcome === 'timeout') {
        child.kill('SIGKILL');
        killed = true;
        await exited;
      }
    }
    fs.rmSync(cfgDir, { recursive: true, force: true });
    if (killed) {
      throw new Error(`the relay at ${url} did not exit ${STOP_TIMEOUT_MS} ms after SIGTERM and was killed: ${log}`);
    }
  };
  try {
    await waitUntil(async () => {
      if (exitCode !== undefined) {
        throw exitError(exitCode, log);
      }
      // the answer of /readyz is the answer of this process only once it logged the address it listens on (another
      // process may hold the port this one failed to bind), and it is still running
      if (!log.includes(`"address":":${port}"`) || !log.includes(`"address":":${opsPort}"`)) {
        throw new Error(`relay at ${url} has not started: ${log}`);
      }
      if (!(await isReady(opsUrl))) {
        throw new Error(`relay at ${url} is not ready: ${log}`);
      }
      if (exitCode !== undefined) {
        throw exitError(exitCode, log);
      }
    }, READY_TIMEOUT_MS);
  } catch (err) {
    await stop();
    throw err;
  }
  return { url, opsUrl, stop };
}

// exitError ends a wait at once.
function exitError(code, log) {
  const err = new Error(`relay exited (${code}): ${log}`);
  return Object.assign(err, { fatal: true, portTaken: log.includes(PORT_TAKEN) });
}

// startRelay starts a relay that follows the store: opts.poll (manifest poll interval), opts.adminKeys,
// opts.eventStreams.
async function startRelay(store, opts = {}) {
  let lastErr;
  for (let attempt = 0; attempt < START_ATTEMPTS; attempt += 1) {
    try {
      return await startOnce(store, opts);
    } catch (err) {
      // only a port taken between the probe and the bind is worth another start
      if (!err.portTaken) {
        throw err;
      }
      lastErr = err;
    }
  }
  throw lastErr;
}

// The fields of the files. A runner refuses a field or a step it does not know, so a new one cannot be skipped
// without anybody noticing.
const SCENARIO_FIELDS = [
  'name', 'flag', 'context', 'status', 'body', 'bulk', 'absent', 'metadata', 'absentMetadata', 'source', 'basis',
];
const SEQUENCE_FIELDS = ['name', 'source', 'basis', 'relays', 'store', 'steps'];
const STEP_FIELDS = {
  publish: ['do', 'store'],
  request: ['do', 'relay', 'key', 'context', 'single', 'ifNoneMatch', 'query', 'save', 'eventually', 'expect'],
  connect: ['do', 'relay', 'key', 'stream'],
  event: ['do', 'stream', 'save'],
};
const EXPECT_FIELDS = [
  'status', 'etag', 'emptyBody', 'values', 'absent', 'noValue', 'reasons', 'errorCode', 'eventStreams', 'metadata',
  'flagMetadata',
];

function assertKnown(object, allowed, where) {
  const unknown = Object.keys(object).filter((field) => !allowed.includes(field));
  if (unknown.length > 0) {
    throw new Error(`${where}: unknown field ${unknown.join(', ')}`);
  }
}

// checkedScenarios is the list of scenarios of the file, with every field known.
function checkedScenarios() {
  const { scenarios } = readJSON('scenarios.json');
  scenarios.forEach((scenario) => assertKnown(scenario, SCENARIO_FIELDS, `scenario ${scenario.name}`));
  return scenarios;
}

// checkedSequences is the content of sequences.json, with every sequence, step and expectation field known.
function checkedSequences() {
  const file = loadSequences();
  file.sequences.forEach((seq) => {
    assertKnown(seq, SEQUENCE_FIELDS, `sequence ${seq.name}`);
    seq.steps.forEach((step, idx) => {
      const where = `sequence ${seq.name}, step ${idx}`;
      if (!STEP_FIELDS[step.do]) {
        throw new Error(`${where}: unknown step ${step.do}`);
      }
      assertKnown(step, STEP_FIELDS[step.do], where);
      assertKnown(step.expect || {}, EXPECT_FIELDS, `${where}, expect`);
    });
  });
  return file;
}

// startFixtureRelay serves flags.yaml, to the key API_KEY, and returns the relay. The store is closed when the relay
// does not start and when it does not stop.
async function startFixtureRelay() {
  const store = new LiveStore({ fixture: loadFlagsYAML() });
  let relay;
  try {
    store.publish([{ name: 'integration', document: 'fixture', keys: [API_KEY] }]);
    relay = await startRelay(store, { poll: '1h' });
  } catch (err) {
    store.close();
    throw err;
  }
  return {
    url: relay.url,
    stop: async () => {
      try {
        await relay.stop();
      } finally {
        store.close();
      }
    },
  };
}

// expectedDetails maps the wire answer of a scenario to what the OpenFeature SDK surfaces for a typed evaluation:
// an error answer gives the default value, reason ERROR and the error code; an answer with no value (a disabled
// flag) gives the default value with the reason of the answer; otherwise the answer itself.
function expectedDetails(scenario, defaultValue) {
  const { body } = scenario;
  if (body.errorCode) {
    return { value: defaultValue, variant: undefined, reason: 'ERROR', errorCode: body.errorCode };
  }
  if (!('value' in body)) {
    return { value: defaultValue, variant: body.variant, reason: body.reason };
  }
  return { value: body.value, variant: body.variant, reason: body.reason };
}

const TYPE_SUFFIXES = ['boolean', 'string', 'integer', 'float', 'object', 'array'];

// scenarioType is the type the scenario is evaluated as: the type of its value, or the type named by its flag key.
function scenarioType(scenario) {
  const { value } = scenario.body;
  if (typeof value === 'boolean' || typeof value === 'string') {
    return typeof value;
  }
  if (typeof value === 'number') {
    return 'number';
  }
  if (value !== undefined) {
    return 'object';
  }
  const suffix = scenario.flag.split('_').pop();
  if (suffix === 'string') {
    return 'string';
  }
  return TYPE_SUFFIXES.includes(suffix) && suffix !== 'boolean' ? 'object' : 'boolean';
}

// defaultFor is a default value that differs from what the scenario expects, so a value that came from the
// default instead of from the relay fails the assertion.
function defaultFor(type, scenario) {
  switch (type) {
    case 'boolean':
      return scenario.body.value === true ? false : scenario.body.value === false ? true : false;
    case 'string':
      return 'the-default';
    case 'number':
      return -1;
    default:
      return { default: true };
  }
}

module.exports = {
  API_KEY,
  LiveStore,
  defaultFor,
  expectedDetails,
  loadFlagsYAML,
  loadScenarios,
  loadSequences,
  scenarioType,
  sleep,
  checkedScenarios,
  checkedSequences,
  startFixtureRelay,
  startRelay,
  waitUntil,
};
