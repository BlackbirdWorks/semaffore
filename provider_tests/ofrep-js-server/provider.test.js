'use strict';

// The official OFREP provider for Node.js (@openfeature/ofrep-provider) with the OpenFeature server SDK, against a
// real relay that serves ../ofrep-scenarios/flags.yaml. Every scenario of scenarios.json is evaluated through the
// OpenFeature client and the details the SDK surfaces are compared with what the scenario expects.

const { afterAll, beforeAll, describe, expect, test } = require('@jest/globals');
const { OFREPProvider } = require('@openfeature/ofrep-provider');
const { OpenFeature } = require('@openfeature/server-sdk');

const {
  API_KEY, defaultFor, expectedDetails, checkedScenarios, scenarioType, startFixtureRelay,
} = require('../js/harness');

const scenarios = checkedScenarios();
const DETAILS = {
  boolean: 'getBooleanDetails', string: 'getStringDetails', number: 'getNumberDetails', object: 'getObjectDetails',
};

describe('OFREP provider for Node.js', () => {
  let ran = 0;
  let relay;
  let client;

  beforeAll(async () => {
    relay = await startFixtureRelay();
    await OpenFeature.setProviderAndWait(
      new OFREPProvider({ baseUrl: relay.url, headers: [['X-API-Key', API_KEY]] }),
    );
    client = OpenFeature.getClient();
  });

  afterAll(async () => {
    await OpenFeature.close();
    await relay.stop();
    // every scenario of the file ran
    expect(ran).toBe(scenarios.length);
  });

  test.each(scenarios.map((scenario) => [scenario.name, scenario]))('single: %s', async (_name, scenario) => {
    ran += 1;
    const type = scenarioType(scenario);
    const fallback = defaultFor(type, scenario);
    const got = await client[DETAILS[type]](scenario.flag, fallback, scenario.context);
    const want = expectedDetails(scenario, fallback);

    expect(got.flagKey).toBe(scenario.flag);
    expect(got.value).toEqual(want.value);
    expect(got.variant).toBe(want.variant);
    expect(got.reason).toBe(want.reason);
    expect(got.errorCode).toBe(want.errorCode);
    if (want.errorCode) {
      expect(typeof got.errorMessage).toBe('string');
    } else {
      expect(got.errorMessage).toBeUndefined();
    }
    // As in the conformance suite: a scenario without metadata does not check it. The provider keeps the primitive
    // entries of the flag metadata and drops objects, arrays and null.
    for (const [key, value] of Object.entries(scenario.metadata || {})) {
      expect(got.flagMetadata[key]).toEqual(value);
    }
    if (scenario.metadata) {
      for (const key of scenario.absentMetadata || []) {
        expect(got.flagMetadata).not.toHaveProperty(key);
      }
    }
  });
});
