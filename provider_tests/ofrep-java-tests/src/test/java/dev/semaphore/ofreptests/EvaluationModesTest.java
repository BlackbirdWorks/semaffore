package dev.semaphore.ofreptests;

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.openfeature.contrib.providers.gofeatureflag.bean.EvaluationType;
import dev.openfeature.contrib.providers.gofeatureflag.GoFeatureFlagProvider;
import dev.openfeature.contrib.providers.gofeatureflag.GoFeatureFlagProviderOptions;
import dev.openfeature.sdk.Client;
import dev.openfeature.sdk.ErrorCode;
import dev.openfeature.sdk.FlagEvaluationDetails;
import dev.openfeature.sdk.MutableContext;
import dev.openfeature.sdk.OpenFeatureAPI;
import dev.openfeature.sdk.Reason;
import dev.openfeature.sdk.Value;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Each flag asked for as each type, in process and remote. The provider words its errors itself in each mode, and only
 * remote mode has gofeatureflag_cacheable in the metadata: neither is compared.
 *
 * <p>Two differences are expected, both made by the provider and the same against the Go relay of semaphore:
 * in remote mode it answers FLAG_NOT_FOUND for a disabled flag, which in process is DISABLED; and in process it gives an
 * integer flag asked as a double, which in remote mode is a TYPE_MISMATCH.
 */
class EvaluationModesTest {
    private static final List<String> TYPES = List.of("boolean", "string", "integer", "double", "object");
    private static final List<String> FLAGS = List.of(
            "bool_targeting_match", "disabled_bool", "string_key", "disabled_string", "double_key", "disabled_float",
            "integer_key", "disabled_int", "object_key", "disabled_interface", "flag-use-evaluation-context-enrichment",
            "does_not_exists");

    private static Relay relay;
    private static Client remote;
    private static Client inProcess;

    @BeforeAll
    static void start() throws Exception {
        relay = Relay.start(Files.readString(Scenarios.DIR.resolve("../flags.yaml")));
        remote = client("remote", EvaluationType.REMOTE);
        inProcess = client("in-process", EvaluationType.IN_PROCESS);
    }

    @AfterAll
    static void stop() throws Exception {
        OpenFeatureAPI.getInstance().shutdown();
        relay.close();
    }

    private static Client client(String domain, EvaluationType type) throws Exception {
        OpenFeatureAPI.getInstance().setProviderAndWait(domain, new GoFeatureFlagProvider(
                GoFeatureFlagProviderOptions.builder()
                        .endpoint(relay.url)
                        .apiKey(Scenarios.API_KEY)
                        .evaluationType(type)
                        .build()));
        return OpenFeatureAPI.getInstance().getClient(domain);
    }

    static Stream<Arguments> cases() {
        return FLAGS.stream().flatMap(flag -> TYPES.stream().map(type -> Arguments.of(flag, type)));
    }

    @ParameterizedTest(name = "{0} as {1}")
    @MethodSource("cases")
    void sameAnswerInBothModes(String flag, String type) {
        List<Object> remoteAnswer = answer(remote, flag, type);
        List<Object> localAnswer = answer(inProcess, flag, type);
        if (flag.startsWith("disabled_")) {
            assertEquals(ErrorCode.FLAG_NOT_FOUND, remoteAnswer.get(2));
            assertEquals(Reason.DISABLED.toString(), localAnswer.get(1));
            // both give the default of the caller
            assertEquals(remoteAnswer.get(0), localAnswer.get(0));
        } else if (flag.equals("integer_key") && type.equals("double")) {
            assertEquals(ErrorCode.TYPE_MISMATCH, remoteAnswer.get(2));
            assertEquals(List.of(100.0, Reason.TARGETING_MATCH.toString()), localAnswer.subList(0, 2));
        } else {
            assertEquals(remoteAnswer, localAnswer);
        }
    }

    private static List<Object> answer(Client client, String flag, String type) {
        MutableContext context = new MutableContext("d45e303a-38c2-11ed-a261-0242ac120002");
        context.add("email", "john.doe@gofeatureflag.org");
        FlagEvaluationDetails<?> got = switch (type) {
            case "boolean" -> client.getBooleanDetails(flag, false, context);
            case "string" -> client.getStringDetails(flag, "default", context);
            case "integer" -> client.getIntegerDetails(flag, 123, context);
            case "double" -> client.getDoubleDetails(flag, 123.45, context);
            default -> client.getObjectDetails(flag, new Value("default"), context);
        };
        List<Object> answer = new ArrayList<>();
        answer.add(got.getValue() instanceof Value value ? value.asObject().toString() : got.getValue());
        answer.add(got.getReason());
        answer.add(got.getErrorCode());
        // an error answer has the variant and the metadata of the flag only in remote mode
        if (got.getErrorCode() == null) {
            answer.add(got.getVariant());
            var metadata = got.getFlagMetadata().asUnmodifiableMap();
            var kept = new java.util.TreeMap<>(metadata);
            kept.remove("gofeatureflag_cacheable");
            answer.add(kept);
        }
        return answer;
    }
}
