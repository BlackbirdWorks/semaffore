package dev.semaphore.ofreptests;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.fasterxml.jackson.databind.JsonNode;
import dev.openfeature.contrib.providers.ofrep.OfrepProvider;
import dev.openfeature.contrib.providers.ofrep.OfrepProviderOptions;
import dev.openfeature.sdk.Client;
import dev.openfeature.sdk.EvaluationContext;
import dev.openfeature.sdk.FlagEvaluationDetails;
import dev.openfeature.sdk.ImmutableContext;
import dev.openfeature.sdk.OpenFeatureAPI;
import dev.openfeature.sdk.Value;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * The official OFREP provider for Java (dev.openfeature.contrib.providers:ofrep) with the OpenFeature Java SDK, against
 * a real relay that serves ../ofrep-scenarios/flags.yaml. Every scenario of scenarios.json is evaluated through the
 * OpenFeature client and the details the SDK surfaces are compared with what the scenario expects. The sequences of
 * sequences.json need the bulk, ETag and change stream features of a web provider: this provider has none.
 */
class OfrepProviderTest {
    private static final String DEFAULT_STRING = "the-default";
    private static final int DEFAULT_NUMBER = -1;
    /** The answers of this provider that differ from the scenarios, by scenario name (provider-answers.json). */
    private static Map<String, JsonNode> answers;
    private static final Set<String> ANSWERED = ConcurrentHashMap.newKeySet();
    private static final AtomicInteger RAN = new AtomicInteger();
    private static List<Scenarios.Scenario> scenarios;
    private static Relay relay;
    private static Client client;

    @BeforeAll
    static void start() throws Exception {
        scenarios = Scenarios.load();
        answers = Scenarios.providerAnswers("java");
        relay = Relay.start(Scenarios.flagsYaml());
        OpenFeatureAPI.getInstance().setProviderAndWait(OfrepProvider.constructProvider(OfrepProviderOptions.builder()
                .baseUrl(relay.url)
                .headers(ImmutableMap.of("X-API-Key", ImmutableList.of(Scenarios.API_KEY)))
                .build()));
        client = OpenFeatureAPI.getInstance().getClient();
    }

    @AfterAll
    static void stop() throws Exception {
        try {
            // every scenario of the file ran
            assertEquals(scenarios.size(), RAN.get(), "scenarios run");
            // every entry of the file names a scenario, and the provider answered it as the entry says
            assertEquals(answers.keySet(), ANSWERED, "provider answers used");
        } finally {
            try {
                OpenFeatureAPI.getInstance().shutdown();
            } finally {
                relay.close();
            }
        }
    }

    @TestFactory
    Stream<DynamicTest> singleEvaluation() {
        return scenarios.stream().map(s -> dynamicTest(s.name(), () -> check(s)));
    }

    /** The type the scenario is evaluated as: the type of its value, or the type its flag key names. */
    private static String type(Scenarios.Scenario s) {
        Object value = s.body().get("value");
        if (value instanceof Boolean) {
            return "boolean";
        }
        if (value instanceof String) {
            return "string";
        }
        if (value instanceof Number) {
            return s.flag().endsWith("_integer") ? "integer" : "float";
        }
        if (value != null) {
            return "object";
        }
        String suffix = s.flag().substring(s.flag().lastIndexOf('_') + 1);
        if (suffix.equals("string")) {
            return "string";
        }
        return List.of("integer", "float", "object", "array").contains(suffix) ? "object" : "boolean";
    }

    /** The JSON like form of an SDK value: a map, a list or a primitive. */
    private static Object plain(Value value) {
        if (value.isStructure()) {
            Map<String, Object> out = new HashMap<>();
            value.asStructure().asMap().forEach((key, item) -> out.put(key, plain(item)));
            return out;
        }
        if (value.isList()) {
            return value.asList().stream().map(OfrepProviderTest::plain).toList();
        }
        return value.asObject();
    }

    private static EvaluationContext context(Map<String, Object> raw) {
        Map<String, Value> attributes = new HashMap<>();
        String targetingKey = null;
        for (Map.Entry<String, Object> entry : raw.entrySet()) {
            if (entry.getKey().equals("targetingKey") && entry.getValue() instanceof String key) {
                targetingKey = key;
            } else {
                attributes.put(entry.getKey(), Value.objectToValue(entry.getValue()));
            }
        }
        return new ImmutableContext(targetingKey == null ? "" : targetingKey, attributes);
    }

    private static void check(Scenarios.Scenario s) {
        RAN.incrementAndGet();
        EvaluationContext ctx = context(s.context());
        Object want = s.body().get("value");
        String errorCode = (String) s.body().get("errorCode");
        boolean hasValue = errorCode == null && s.body().containsKey("value");
        FlagEvaluationDetails<?> got;
        Object fallback;
        // the default differs from the expected value, so a value that came from the default fails
        switch (type(s)) {
            case "integer" -> {
                fallback = DEFAULT_NUMBER;
                got = client.getIntegerDetails(s.flag(), DEFAULT_NUMBER, ctx);
            }
            case "float" -> {
                fallback = (double) DEFAULT_NUMBER;
                got = client.getDoubleDetails(s.flag(), (double) DEFAULT_NUMBER, ctx);
            }
            case "string" -> {
                fallback = DEFAULT_STRING;
                got = client.getStringDetails(s.flag(), DEFAULT_STRING, ctx);
            }
            case "object" -> {
                fallback = Map.of("default", true);
                got = client.getObjectDetails(s.flag(), Value.objectToValue(fallback), ctx);
            }
            default -> {
                fallback = !Boolean.TRUE.equals(want);
                got = client.getBooleanDetails(s.flag(), (Boolean) fallback, ctx);
            }
        }
        Object gotValue = got.getValue() instanceof Value v ? plain(v) : got.getValue();
        Object wantValue = hasValue ? want : fallback;
        if (wantValue instanceof Number n && !(wantValue instanceof Double) && type(s).equals("float")) {
            wantValue = n.doubleValue();
        }

        assertEquals(s.flag(), got.getFlagKey());
        JsonNode answer = answers.get(s.name());
        if (answer != null) {
            ANSWERED.add(s.name());
            assertEquals(fallback, gotValue, "value");
            assertEquals(answer.get("reason").asText(), got.getReason(), "reason");
            assertNull(got.getVariant(), "variant");
            assertEquals(answer.get("errorCode").asText(), got.getErrorCode().name(), "error code");
            assertNotNull(got.getErrorMessage());
            return;
        }
        assertEquals(wantValue, gotValue, "value");
        if (errorCode != null) {
            assertEquals("ERROR", got.getReason(), "reason");
            assertEquals(errorCode, got.getErrorCode() == null ? null : got.getErrorCode().name(), "error code");
            assertNotNull(got.getErrorMessage());
        } else {
            assertEquals(s.body().get("variant"), got.getVariant(), "variant");
            assertEquals(s.body().get("reason"), got.getReason(), "reason");
            assertNull(got.getErrorCode(), "error code");
            assertNull(got.getErrorMessage(), "error message");
        }
        // a scenario without metadata does not check it; the provider keeps the boolean, string and number entries
        if (s.metadata() != null) {
            Map<String, Object> metadata = got.getFlagMetadata().asUnmodifiableMap();
            s.metadata().forEach((key, value) -> assertEquals(value, metadata.get(key), "metadata " + key));
            s.absentMetadata().forEach(key -> assertFalse(metadata.containsKey(key), "metadata " + key));
        }
    }
}
