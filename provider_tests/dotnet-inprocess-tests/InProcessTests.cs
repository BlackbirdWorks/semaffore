using OfrepTests;
using OpenFeature;
using OpenFeature.Model;
using OpenFeature.Providers.GOFeatureFlag;
using OpenFeature.Providers.GOFeatureFlag.Models;
using Value = OpenFeature.Model.Value;

namespace InProcessTests;

/// <summary>
/// The GO Feature Flag provider for .NET that can evaluate in process, against a real relay that serves ../flags.yaml:
/// each flag asked for as each type, in process and remote. The provider words its errors itself in each mode, and only
/// remote mode has gofeatureflag_cacheable in the metadata: neither is compared.
///
/// differences.txt lists the answers that differ. All of them are made by the provider, and the Go relay of semaphore
/// gives the same list: in remote mode an answer of another type has no error type (or General), and a disabled flag
/// gives 0 or nothing where in process it gives the default of the caller or a TypeMismatch. A difference that is not
/// listed fails the test, and so does a listed one that no longer shows.
///
/// One difference is not of those kinds: object_key asked as an object, its own type, is answered in remote mode with
/// the default and a General error, and in process with the object.
/// </summary>
[TestFixture]
public class EvaluationModesTests
{
    private static readonly string[] Types = ["boolean", "string", "integer", "double", "object"];

    private static readonly string[] Flags =
    [
        "bool_targeting_match", "disabled_bool", "string_key", "disabled_string", "double_key", "disabled_float",
        "integer_key", "disabled_int", "object_key", "disabled_interface", "flag-use-evaluation-context-enrichment",
        "does_not_exists",
    ];

    private Relay relay = null!;
    private FeatureClient remote = null!;
    private FeatureClient inProcess = null!;

    [OneTimeSetUp]
    public async Task Start()
    {
        relay = await Relay.StartAsync(File.ReadAllText(Path.Combine(Scenarios.Dir, "..", "flags.yaml")));
        remote = await Client("remote", EvaluationType.Remote);
        inProcess = await Client("in-process", EvaluationType.InProcess);
    }

    [OneTimeTearDown]
    public async Task Stop()
    {
        await Api.Instance.ShutdownAsync();
        relay.Dispose();
    }

    private async Task<FeatureClient> Client(string domain, EvaluationType type)
    {
        await Api.Instance.SetProviderAsync(domain, new GOFeatureFlagProvider(new GOFeatureFlagProviderOptions
        {
            Endpoint = relay.Url,
            ApiKey = Scenarios.ApiKey,
            EvaluationType = type,
        }));
        return Api.Instance.GetClient(domain);
    }

    private static async Task<List<string>> Answer(FeatureClient client, string flag, string type)
    {
        var context = EvaluationContext.Builder()
            .SetTargetingKey("d45e303a-38c2-11ed-a261-0242ac120002")
            .Set("email", "john.doe@gofeatureflag.org")
            .Build();

        List<string> Parts<T>(FlagEvaluationDetails<T> got, string value)
        {
            var parts = new List<string> { value, got.Reason ?? "", got.ErrorType.ToString() };
            // an error answer has the variant and the metadata of the flag only in one mode
            if (got.ErrorType != OpenFeature.Constant.ErrorType.None)
            {
                return parts;
            }

            parts.Add(got.Variant ?? "");
            foreach (var key in new[] { "description", "pr_link" })
            {
                parts.Add(got.FlagMetadata?.GetString(key) ?? "");
            }

            return parts;
        }

        switch (type)
        {
            case "boolean":
                var b = await client.GetBooleanDetailsAsync(flag, false, context);
                return Parts(b, b.Value.ToString());
            case "string":
                var s = await client.GetStringDetailsAsync(flag, "default", context);
                return Parts(s, s.Value);
            case "integer":
                var i = await client.GetIntegerDetailsAsync(flag, 123, context);
                return Parts(i, i.Value.ToString());
            case "double":
                var d = await client.GetDoubleDetailsAsync(flag, 123.45, context);
                return Parts(d, d.Value.ToString(System.Globalization.CultureInfo.InvariantCulture));
            default:
                var o = await client.GetObjectDetailsAsync(flag, new Value("default"), context);
                return Parts(o, Text(o.Value));
        }
    }

    private static string Text(Value value)
    {
        if (value.IsStructure)
        {
            return "{" + string.Join(",", value.AsStructure!.AsDictionary()
                .OrderBy(field => field.Key, StringComparer.Ordinal)
                .Select(field => field.Key + ":" + Text(field.Value))) + "}";
        }

        return Convert.ToString(value.AsObject, System.Globalization.CultureInfo.InvariantCulture) ?? "null";
    }

    [Test]
    public async Task SameAnswerInBothModes()
    {
        var differences = new List<string>();
        foreach (var flag in Flags)
        {
            foreach (var type in Types)
            {
                var want = string.Join("|", await Answer(remote, flag, type));
                var got = string.Join("|", await Answer(inProcess, flag, type));
                if (want != got)
                {
                    differences.Add($"{flag} as {type}: remote {want} / in process {got}");
                }
            }
        }

        var listed = await File.ReadAllLinesAsync(Path.Combine(Scenarios.Dir, "..", "dotnet-inprocess-tests", "differences.txt"));
        Assert.That(differences, Is.EqualTo(listed), string.Join("\n", differences));
    }
}
