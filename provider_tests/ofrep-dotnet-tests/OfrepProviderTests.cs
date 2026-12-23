using System.Text.Json.Nodes;
using OpenFeature;
using OpenFeature.Constant;
using OpenFeature.Model;
using OpenFeature.Providers.Ofrep;
using OpenFeature.Providers.Ofrep.Configuration;
using Value = OpenFeature.Model.Value;

namespace OfrepTests;

/// <summary>
/// The official OFREP provider for .NET (OpenFeature.Providers.Ofrep) with the OpenFeature .NET SDK, against a real
/// relay that serves ../ofrep-scenarios/flags.yaml. Every scenario of scenarios.json is evaluated through the
/// OpenFeature client and the details the SDK surfaces are compared with what the scenario expects. The sequences of
/// sequences.json need the bulk, ETag and change stream features of a web provider: this provider has none.
/// </summary>
[TestFixture]
public class OfrepProviderTests
{
    private const string DefaultString = "the-default";
    private const int DefaultNumber = -1;

    /// <summary>The answers of this provider that differ from the scenarios, by scenario name (provider-answers.json).</summary>
    private static readonly IReadOnlyDictionary<string, JsonObject> Answers = Scenarios.ProviderAnswers("dotnet");

    private static readonly HashSet<string> Answered = [];

    private static readonly IReadOnlyList<Scenario> All = Scenarios.Load();
    private static int _ran;
    private Relay _relay = null!;
    private FeatureClient _client = null!;

    public static IEnumerable<TestCaseData> Cases() => All.Select(s => new TestCaseData(s).SetName($"single: {s.Name}"));

    [OneTimeSetUp]
    public async Task Start()
    {
        _relay = await Relay.StartAsync(Scenarios.FlagsYaml());
        var options = new OfrepOptions(_relay.Url) { Headers = new Dictionary<string, string> { ["X-API-Key"] = Scenarios.ApiKey } };
        await Api.Instance.SetProviderAsync(new OfrepProvider(options));
        _client = Api.Instance.GetClient("ofrep");
    }

    [OneTimeTearDown]
    public async Task Stop()
    {
        await Api.Instance.ShutdownAsync();
        _relay.Dispose();
        // every scenario of the file ran
        Assert.That(_ran, Is.EqualTo(All.Count), "scenarios run");
        // every entry of the file names a scenario, and the provider answered it as the entry says
        Assert.That(Answered, Is.EquivalentTo(Answers.Keys), "provider answers used");
    }

    /// <summary>The type the scenario is evaluated as: the type of its value, or the type its flag key names.</summary>
    private static string KindOf(Scenario s)
    {
        var value = s.Body["value"];
        if (value is JsonValue json)
        {
            if (json.TryGetValue<bool>(out _))
            {
                return "boolean";
            }

            if (json.TryGetValue<string>(out _))
            {
                return "string";
            }

            return s.Flag.EndsWith("_integer") ? "integer" : "float";
        }

        if (value != null)
        {
            return "object";
        }

        var suffix = s.Flag[(s.Flag.LastIndexOf('_') + 1)..];
        if (suffix == "string")
        {
            return "string";
        }

        return suffix is "integer" or "float" or "object" or "array" ? "object" : "boolean";
    }

    private static Value ToValue(JsonNode? node) => node switch
    {
        null => new Value(),
        JsonObject obj => new Value(StructureOf(obj)),
        JsonArray arr => new Value(arr.Select(ToValue).ToList()),
        JsonValue v when v.TryGetValue<bool>(out var b) => new Value(b),
        JsonValue v when v.TryGetValue<string>(out var str) => new Value(str),
        JsonValue v when v.TryGetValue<int>(out var i) => new Value(i),
        JsonValue v => new Value(v.GetValue<double>()),
        _ => throw new InvalidOperationException("unsupported JSON"),
    };

    private static Structure StructureOf(JsonObject obj)
    {
        var builder = Structure.Builder();
        foreach (var (key, node) in obj)
        {
            builder.Set(key, ToValue(node));
        }

        return builder.Build();
    }

    private static EvaluationContext ContextOf(JsonObject raw)
    {
        var builder = EvaluationContext.Builder();
        foreach (var (key, node) in raw)
        {
            if (key == "targetingKey" && node is JsonValue v && v.TryGetValue<string>(out var targetingKey))
            {
                builder.SetTargetingKey(targetingKey);
            }
            else
            {
                builder.Set(key, ToValue(node));
            }
        }

        return builder.Build();
    }

    /// <summary>The JSON form of an SDK value, to compare it with the JSON of the scenario.</summary>
    private static JsonNode? Plain(Value value)
    {
        if (value.IsNull)
        {
            return null;
        }

        if (value.IsStructure)
        {
            return new JsonObject(value.AsStructure!.AsDictionary().Select(p => KeyValuePair.Create(p.Key, Plain(p.Value))));
        }

        if (value.IsList)
        {
            return new JsonArray(value.AsList!.Select(Plain).ToArray());
        }

        if (value.IsBoolean)
        {
            return JsonValue.Create(value.AsBoolean!.Value);
        }

        if (value.IsString)
        {
            return JsonValue.Create(value.AsString!);
        }

        return JsonValue.Create(value.AsDouble!.Value);
    }

    private static string Canonical(JsonNode? node) => node switch
    {
        null => "null",
        JsonObject obj => "{" + string.Join(",", obj.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"\"{p.Key}\":{Canonical(p.Value)}")) + "}",
        JsonArray arr => "[" + string.Join(",", arr.Select(Canonical)) + "]",
        JsonValue v when v.TryGetValue<bool>(out var b) => b ? "true" : "false",
        JsonValue v when v.TryGetValue<string>(out var s) => System.Text.Json.JsonSerializer.Serialize(s),
        JsonValue v => v.GetValue<double>().ToString("R", System.Globalization.CultureInfo.InvariantCulture),
        _ => throw new InvalidOperationException("unsupported JSON"),
    };

    private static string ErrorName(ErrorType type) =>
        string.Concat(type.ToString().Select((c, i) => i > 0 && char.IsUpper(c) ? "_" + c : c.ToString())).ToUpperInvariant();

    /// <summary>What one evaluation gave, and the default it was asked with.</summary>
    private sealed record Evaluated(JsonNode? Fallback, JsonNode? Value, ErrorType Error, string? Message,
        string? Variant, string? Reason, ImmutableMetadata? Metadata);

    private static Evaluated Of<T>(FlagEvaluationDetails<T> d, JsonNode fallback, JsonNode? value) =>
        new(fallback, value, d.ErrorType, d.ErrorMessage, d.Variant, d.Reason, d.FlagMetadata);

    // the default differs from the expected value, so a value that came from the default fails
    private async Task<Evaluated> Evaluate(Scenario s)
    {
        var ctx = ContextOf(s.Context);
        switch (KindOf(s))
        {
            case "integer":
            {
                var d = await _client.GetIntegerDetailsAsync(s.Flag, DefaultNumber, ctx);
                return Of(d, JsonValue.Create((double)DefaultNumber), JsonValue.Create((double)d.Value));
            }
            case "float":
            {
                var d = await _client.GetDoubleDetailsAsync(s.Flag, DefaultNumber, ctx);
                return Of(d, JsonValue.Create((double)DefaultNumber), JsonValue.Create(d.Value));
            }
            case "string":
            {
                var d = await _client.GetStringDetailsAsync(s.Flag, DefaultString, ctx);
                return Of(d, JsonValue.Create(DefaultString)!, JsonValue.Create(d.Value));
            }
            case "object":
            {
                var fallback = new JsonObject { ["default"] = true };
                var d = await _client.GetObjectDetailsAsync(s.Flag, ToValue(fallback), ctx);
                return Of(d, fallback, Plain(d.Value));
            }
            default:
            {
                var wantTrue = s.Body["value"]?.GetValue<bool>() == true;
                var d = await _client.GetBooleanDetailsAsync(s.Flag, !wantTrue, ctx);
                return Of(d, JsonValue.Create(!wantTrue), JsonValue.Create(d.Value));
            }
        }
    }

    private static void AssertError(Scenario s, string errorCode, Evaluated got)
    {
        if (Answers.TryGetValue(s.Name, out var answer))
        {
            lock (Answered)
            {
                Answered.Add(s.Name);
            }

            Assert.That(got.Reason, Is.EqualTo(answer["reason"]?.GetValue<string>()), "reason");
            Assert.That(ErrorName(got.Error), Is.EqualTo(answer["errorCode"]!.GetValue<string>()), "error code");
        }
        else
        {
            Assert.That(got.Reason, Is.EqualTo(Reason.Error), "reason");
            Assert.That(ErrorName(got.Error), Is.EqualTo(errorCode), "error code");
        }

        Assert.That(got.Message, Is.Not.Null);
    }

    private static void AssertMetadata(Scenario s, ImmutableMetadata? gotMetadata)
    {
        // a scenario without metadata does not check it; the provider keeps what the relay sends
        if (s.Metadata == null)
        {
            return;
        }

        Assert.That(gotMetadata, Is.Not.Null);
        foreach (var (key, want) in s.Metadata)
        {
            var wantValue = want!.AsValue();
            if (wantValue.TryGetValue<bool>(out var wantBool))
            {
                Assert.That(gotMetadata!.GetBool(key), Is.EqualTo(wantBool), $"metadata {key}");
            }
            else if (wantValue.TryGetValue<string>(out var wantString))
            {
                Assert.That(gotMetadata!.GetString(key), Is.EqualTo(wantString), $"metadata {key}");
            }
            else if (wantValue.TryGetValue<int>(out var wantInt))
            {
                Assert.That(gotMetadata!.GetInt(key), Is.EqualTo(wantInt), $"metadata {key}");
            }
            else
            {
                Assert.That(gotMetadata!.GetDouble(key), Is.EqualTo(wantValue.GetValue<double>()), $"metadata {key}");
            }
        }

        foreach (var key in s.AbsentMetadata)
        {
            Assert.That(gotMetadata!.GetBool(key), Is.Null, $"metadata {key}");
            Assert.That(gotMetadata.GetString(key), Is.Null, $"metadata {key}");
            Assert.That(gotMetadata.GetInt(key), Is.Null, $"metadata {key}");
            Assert.That(gotMetadata.GetDouble(key), Is.Null, $"metadata {key}");
        }
    }

    [TestCaseSource(nameof(Cases))]
    public async Task SingleEvaluation(Scenario s)
    {
        Interlocked.Increment(ref _ran);
        var got = await Evaluate(s);
        var errorCode = s.Body["errorCode"]?.GetValue<string>();
        var hasValue = errorCode == null && s.Body.ContainsKey("value");

        Assert.That(Canonical(got.Value), Is.EqualTo(Canonical(hasValue ? s.Body["value"] : got.Fallback)), "value");
        if (errorCode != null)
        {
            AssertError(s, errorCode, got);
        }
        else
        {
            Assert.That(got.Variant, Is.EqualTo(s.Body["variant"]?.GetValue<string>()), "variant");
            Assert.That(got.Reason, Is.EqualTo(s.Body["reason"]?.GetValue<string>()), "reason");
            Assert.That(got.Error, Is.EqualTo(ErrorType.None), "error code");
        }

        AssertMetadata(s, got.Metadata);
    }
}
