# OFREP scenarios

Language neutral description of what the relay answers, shared by every suite that checks it.

| File | Content |
| --- | --- |
| `flags.yaml` | The flags every scenario evaluates. A suite serves this file as its only flag source, to the API key `__SCENARIO_API_KEY__`. |
| `scenarios.json` | One flag and one evaluation context per entry, with the expected single and bulk answer (fields in the `description` of the file). |
| `sequences.json` | Flag documents, evaluation contexts and sequences of steps that need time: a store that changes, relays that follow it, a change stream. |
| `provider-answers.json` | What a provider surfaces for a scenario where it does not follow the answer of the relay (by scenario name). A suite asserts it exactly; see [Provider answers](#provider-answers). |
| `js/harness.js` | The JavaScript helper of the provider suites: starts the real relay binary on a free port, writes the store, reads these files. |
| `store/` | The file store that serves `flags.yaml` to the API key `__SCENARIO_API_KEY__` (a public test value): the flag file `flags/integration.yaml` and the flag set file `flagsets/integration.yaml`. It is committed, not generated; `ofrep-conformance` (`TestFixtureStore`) checks that the flag file is `flags.yaml` and that the flag set file names it and the key. The Python suite copies it for its relay. |
| `py/harness.py` | The same for the Python suite, which copies `store/` instead of writing a store. The Go, Java and .NET suites have their own relay starter and scenario reader in their projects (`ofrep_relay_test.go`, `Relay.java` and `Scenarios.java`, `Relay.cs` and `Scenarios.cs`). |

Each entry has a `source` (`spec`, `provider`, `relay`) and a `basis` that says where the expectation comes from.

## Who runs them

| Suite | Provider | Runs |
| --- | --- | --- |
| `ofrep-conformance` (Go, in process relay) | none, raw HTTP | every scenario (single and bulk), every sequence, every step |
| `go-integration-tests` (`TestOFREPProviderScenarios`) | OFREP provider for Go | every scenario, single evaluation |
| `ofrep-js-server` | `@openfeature/ofrep-provider` | every scenario, single evaluation |
| `ofrep-js-web` | `@openfeature/ofrep-web-provider` | every scenario (bulk evaluation, one context change per scenario) and the sequences one provider can express |
| `ofrep-java-tests` | `dev.openfeature.contrib.providers:ofrep` | every scenario, single evaluation |
| `ofrep-dotnet-tests` | `OpenFeature.Providers.Ofrep` | every scenario, single evaluation |
| `ofrep-python` | `openfeature-provider-ofrep` | every scenario, single evaluation |

The provider suites start the relay binary (`task build-relayproxy` writes `out/bin/semaphore`; `RELAY_BIN` overrides the path), each on a free port. Every starter counts a relay as ready only after it logged its own address and while it is still running, and stops it with a signal, then a kill after a bound (the stop that needed the kill fails the suite). Run them with `task provider-tests`.

## Sequences per provider

The sequences need bulk evaluation, `ETag` and `If-None-Match`, or the change stream: features of a web provider. A provider that evaluates one flag per call has none of them, so it runs no sequence:

| Suite | Sequences | Why |
| --- | --- | --- |
| `ofrep-conformance` | all 14, every step | raw HTTP |
| `ofrep-js-web` | all 14, every step except the list below | web provider: bulk, `ETag`, change stream |
| `go-integration-tests`, `ofrep-js-server`, `ofrep-java-tests`, `ofrep-dotnet-tests`, `ofrep-python` | none | the provider evaluates one flag per call: it sends no bulk request, no `If-None-Match`, and opens no stream |

The single evaluation suites also do not use the bulk fields of a scenario (`bulk`): the bulk answer of every scenario is checked by `ofrep-conformance` and, through the web provider, by `ofrep-js-web`.

## What a provider sees

A suite asserts what the OpenFeature SDK surfaces, not the wire fields. The mapping used by the three suites:

- An error answer (`errorCode`): the default value, reason `ERROR`, the error code.
- An answer with no `value` (a disabled flag): the default value, the `variant` and `reason` of the answer.
- Any other answer: the value, variant and reason of the answer.
- Flag metadata: the boolean, string and number entries (the SDK drops objects, arrays and `null`).
- A bulk item the response does not have (`"bulk": "omitted"`): `FLAG_NOT_FOUND` with reason `ERROR`.
- The bulk item of a flag has the same value, variant, reason, error code and metadata as its single answer (the conformance suite checks it for every scenario).

Every default value differs from the expected value, so a value that came from the default fails the assertion.

## Provider answers

`provider-answers.json` lists the scenarios where an official provider does not surface what the relay answers, with the exact answer of the provider, what an application sees, and where it comes from in the provider source. These are defects of the named version (the latest release): Java `ofrep` 0.0.2 answers `FLAG_NOT_FOUND` for the disabled flag and `INVALID_CONTEXT` for the three targeting key errors. The relay answers as the OFREP document says and as upstream GO Feature Flag does, and the other providers read the answers as the scenarios expect. In all four the value the application gets is correct (the code default); only the error code or the reason differs. A suite pins the answer of the provider and fails when a provider release answers a scenario as the scenario expects, so the entry is removed then.

## Step types of `sequences.json`

A runner reads the `documents` (name to flag YAML), the `contexts` (name to evaluation context) and, per sequence, `store` (the flag sets of the first generation), `relays` (default: one relay `a`, polling every second; `poll`, `stream` to advertise its own change stream, `adminKeys`) and the `steps`.

| Step | Meaning | Raw HTTP runner | Provider runner (`ofrep-js-web`) |
| --- | --- | --- | --- |
| `publish` | Write the next generation of the store: flag sets (`name`, `document`, `keys`; no key is the public flag set). The relays follow within their poll interval. | Write the store. | Same; the provider is then expected to see it. |
| `request` | Bulk evaluation (or the single evaluation of `single`) on relay `relay`, with the key `key` as `X-API-Key` (empty: none) and the context `context`. `ifNoneMatch` and `query` add the header and the query parameters, `$name` is a saved variable, `save` keeps the response tag, `eventually` repeats until the expectation holds. | Send it, assert the `expect` fields. | One provider per (relay, key, context). Asserted on the SDK and on the full answer the provider received (recorded): `status` 200, `values`, `reasons`, `noValue`, `absent`, `flagMetadata`, `metadata` absent, `eventStreams`, `errorCode` (a single evaluation that answers 404 is an item the answer does not have), `etag` (the tag of the last answer: `present`, `same`, `differs`), `save` (that tag). `401` and `403`: the provider fails its initialization as fatal. `ifNoneMatch` (and `query`): the provider's own conditional request is found in its log with that tag and those query values, and answered as `status` says (`304` with the same tag and an empty body, or `200` with a new tag). `eventually` on a provider that held the old answer: a `ConfigurationChanged` event naming the changed flags. |
| `connect` | Open the change stream the bulk answer of the relay advertises, as `stream`. | Open it. | The provider opens it itself; the step asserts that the balancer saw a stream request with the key of the step. |
| `event` | The next `refetchEvaluation` event of the stream that is not older than the published configuration, saved with its `etag` and `lastModified`. | Read it. | The balancer records the event. The provider refetches with exactly its `etag` and `lastModified` and the tag it holds, is answered `200` with a new tag, and tells it with `ConfigurationChanged`. |

`expect` fields: `status`, `etag` (`present`, `same:<name>`, `differs:<name>`), `emptyBody`, `values`, `absent`, `noValue`, `reasons`, `errorCode`, `eventStreams`, `metadata`, `flagMetadata`. A runner refuses a field, a step or an expectation it does not know, and asserts that it ran as many scenarios and sequences as the files have. A scenario without `metadata` does not check it, in every runner. With `metadata`, every runner asserts that each listed entry is present with that exact value and that each `absentMetadata` key is absent; it does not assert that the map holds nothing else (the relay adds its own metadata keys).

After a sequence, the provider runner also asserts for every provider that it told exactly the changes of the full answers it got (one event per answer that changed something, with the sorted names of the flags that changed), that it sent no `If-None-Match` on its first request and always the tag of its last answer afterwards, and that a `304` carries that tag with an empty body and a `200` a different one. A step that asserts nothing fails the suite.

A sequence with two relays (one that notifies, one held behind) is the deployment behind a load balancer: the provider runner starts a small reverse proxy (`startBalancer` in `js/harness.js`) that sends the change stream path to the relay that notifies and everything else to the replica, both relays advertise the proxy as the stream address, and the provider talks to the proxy only. The step `relay` that is not the notifier is the proxy.

## Steps a provider cannot send

The provider runner does not run these steps (list `NOT_EXPRESSIBLE` of `ofrep-js-web/provider.test.js`; the suite fails when a step is neither asserted nor listed, or an entry names no step). Each reason is a property of the provider.

| Sequence | Steps | Reason |
| --- | --- | --- |
| a flag value changed and published; a tag of one context never validates another context; flag sets are isolated | 4; 1 and 3; 3 to 6 | The provider sends `If-None-Match` with the tag of its own last answer only; these steps send a tag it does not hold (another context or flag set, or an answer it has replaced). |
| a replica that is behind answers a change-triggered refetch | 4 and 6 | A provider that follows the stream sends no request between two events; these are conditional requests without the stream query. |
| a replica that is behind, notified with the date only; a made up configuration identity | 4; 1 to 3 | The provider sends `flagConfigEtag` and `flagConfigLastModified` as the stream event gave them (both, never the date alone, never made up values). |

The raw HTTP runner (`ofrep-conformance`) runs all of them.
