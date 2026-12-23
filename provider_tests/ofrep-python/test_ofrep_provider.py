"""The official OFREP provider for Python (openfeature-provider-ofrep) with the OpenFeature Python SDK, against a real
relay that serves ../ofrep-scenarios/flags.yaml. Every scenario of scenarios.json is evaluated through the OpenFeature
client and the details the SDK surfaces are compared with what the scenario expects (value, variant, reason, error
code, metadata). The sequences of sequences.json need the bulk, ETag and change stream features of a web provider,
which this provider does not have: they are not run here."""

import sys
import time
from pathlib import Path

import pytest
from openfeature import api
from openfeature.contrib.provider.ofrep import OFREPProvider
from openfeature.evaluation_context import EvaluationContext
from openfeature.provider import ProviderStatus

sys.path.insert(0, str(Path(__file__).resolve().parent))

import harness  # noqa: E402  (the path above is needed first)

SCENARIOS = harness.checked_scenarios()
TYPE_SUFFIXES = {"string", "integer", "float", "object", "array"}
DEFAULT_STRING = "the-default"
DEFAULT_NUMBER = -1
READY_TIMEOUT_S = 20
READY_POLL_S = 0.05


def scenario_type(scenario):
    """The type the scenario is evaluated as: the type of its value, or the type its flag key names."""
    value = scenario["body"].get("value")
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, str):
        return "string"
    if isinstance(value, (int, float)):
        return "integer" if scenario["flag"].endswith("_integer") else "float"
    if value is not None:
        return "object"
    suffix = scenario["flag"].rsplit("_", 1)[-1]
    if suffix == "string":
        return "string"
    return "object" if suffix in TYPE_SUFFIXES else "boolean"


def default_for(kind, scenario):
    """A default that differs from the expected value, so a value that came from the default fails."""
    if kind == "boolean":
        return scenario["body"].get("value") is not True
    if kind == "string":
        return DEFAULT_STRING
    if kind == "integer":
        return DEFAULT_NUMBER
    if kind == "float":
        return float(DEFAULT_NUMBER)
    return {"default": True}


def evaluation_context(context):
    attributes = dict(context)
    key = attributes.get("targetingKey")
    if isinstance(key, str):
        del attributes["targetingKey"]
        return EvaluationContext(targeting_key=key, attributes=attributes)
    return EvaluationContext(attributes=attributes)


def expected(scenario, fallback):
    """What the SDK surfaces: an error answer gives the default, reason ERROR and the code; an answer with no value
    (a disabled flag) gives the default with the variant and reason of the answer."""
    body = scenario["body"]
    if "errorCode" in body:
        return fallback, None, "ERROR", body["errorCode"]
    if "value" not in body:
        return fallback, body.get("variant"), body["reason"], None
    return body["value"], body.get("variant"), body["reason"], None


@pytest.fixture(scope="module")
def client():
    relay = harness.start_fixture_relay()
    try:
        api.set_provider(
            OFREPProvider(relay.url, headers_factory=lambda: {"X-API-Key": harness.API_KEY}), domain="ofrep"
        )
        client = api.get_client("ofrep")
        # the provider answers only once it is READY: wait for that state, with a failure bound
        deadline = time.monotonic() + READY_TIMEOUT_S
        while client.get_provider_status() != ProviderStatus.READY:
            assert time.monotonic() < deadline, f"the provider is {client.get_provider_status()}, not READY"
            time.sleep(READY_POLL_S)
        yield client
    finally:
        api.shutdown()
        relay.stop()


RAN = []


@pytest.mark.parametrize("scenario", SCENARIOS, ids=[s["name"] for s in SCENARIOS])
def test_single_evaluation(client, scenario):
    RAN.append(scenario["name"])
    kind = scenario_type(scenario)
    fallback = default_for(kind, scenario)
    evaluate = {
        "boolean": client.get_boolean_details,
        "string": client.get_string_details,
        "integer": client.get_integer_details,
        "float": client.get_float_details,
        "object": client.get_object_details,
    }[kind]
    got = evaluate(scenario["flag"], fallback, evaluation_context(scenario["context"]))
    want_value, want_variant, want_reason, want_code = expected(scenario, fallback)

    assert got.value == want_value
    assert type(got.value) is type(want_value)
    assert got.variant == want_variant
    assert str(got.reason.value if got.reason else None) == want_reason
    assert (got.error_code.value if got.error_code else None) == want_code
    assert (got.error_message is not None) == (want_code is not None)
    # a scenario without metadata does not check it; the provider hands the answer's metadata on as it is, and the
    # relay sends the boolean, string and number entries only
    for key, value in (scenario.get("metadata") or {}).items():
        assert got.flag_metadata[key] == value
        assert type(got.flag_metadata[key]) is type(value)
    if scenario.get("metadata"):
        for key in scenario.get("absentMetadata") or []:
            assert key not in got.flag_metadata


def test_every_scenario_ran(client):
    # the parametrised cases of the file run before this one (file order)
    assert sorted(RAN) == sorted(s["name"] for s in SCENARIOS)
