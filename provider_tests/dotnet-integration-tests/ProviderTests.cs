using System.Text;
using OpenFeature.Model;
using OpenFeature;
using OpenFeature.Constant;
using OpenFeature.Contrib.Providers.GOFeatureFlag;
using FluentAssertions;
using Value = OpenFeature.Model.Value;
using OfrepTests;

// The GO Feature Flag provider for .NET, which asks over OFREP. Port of semaphore's
// dotnet-integration-tests/ProviderTests; the relay is started by the suite, on a free port.
namespace ProviderTests;

public class ProviderTests
{
    /// <summary>A key that the relay does not know, in base64.</summary>
    private const string WrongKeyB64 = "aW52YWxpZF9hcGlfa2V5";

    /// <summary>The metadata of every flag here that has some, with what the provider adds.</summary>
    private static readonly Dictionary<string, object> Described = new()
    {
        { "description", "this is a test" },
        { "pr_link", "https://github.com/thomaspoignant/go-feature-flag/pull/916" },
        { "gofeatureflag_cacheable", true }
    };

    private GoFeatureFlagProvider goFeatureFlagProvider;
    private FeatureClient client;
    private EvaluationContext defaultEvaluationContext;
    private Relay relay;

    /// <summary>A relay that serves ../flags.yaml to the key Scenarios.ApiKey.</summary>
    [OneTimeSetUp]
    public async Task StartRelay() =>
        relay = await Relay.StartAsync(File.ReadAllText(Path.Combine(Scenarios.Dir, "..", "flags.yaml")));

    [OneTimeTearDown]
    public void StopRelay() => relay.Dispose();

    // ImmutableMetadata has no public members, so BeEquivalentTo compares nothing in it: it is compared here, by
    // count and by key. A wanted answer has the metadata of Described or none.
    private static void ShouldMatch<T>(FlagEvaluationDetails<T> got, FlagEvaluationDetails<T> want)
    {
        got.Should().BeEquivalentTo(want);
        var described = want.FlagMetadata is { Count: > 0 };
        (got.FlagMetadata?.Count ?? 0).Should().Be(described ? Described.Count : 0);
        if (!described)
        {
            return;
        }

        foreach (var (key, value) in Described)
        {
            object? actual = value is bool ? got.FlagMetadata!.GetBool(key) : got.FlagMetadata!.GetString(key);
            actual.Should().Be(value, "metadata {0}", key);
        }
    }

    [SetUp]
    public async Task Setup()
    {
        goFeatureFlagProvider = new GoFeatureFlagProvider(new GoFeatureFlagProviderOptions
        {
            Endpoint = relay.Url,
            ApiKey = Scenarios.ApiKey,
            Timeout = new TimeSpan(1000 * TimeSpan.TicksPerMillisecond)
        });
        await Api.Instance.SetProviderAsync(goFeatureFlagProvider);
        client = Api.Instance.GetClient("my-app");

        defaultEvaluationContext = EvaluationContext.Builder()
            .Set("targetingKey", "d45e303a-38c2-11ed-a261-0242ac120002") // user unique identifier (mandatory)
            .Set("email", "john.doe@gofeatureflag.org")
            .Set("firstname", "john")
            .Set("lastname", "doe")
            .Set("anonymous", false)
            .Set("professional", true)
            .Set("rate", 3.14)
            .Set("age", 30)
            .Set("admin", true)
            .Set("labels", new Value(new List<Value> { new("pro"), new("beta") }))
            .Set("company_info", Structure.Builder().Set("name","my_company").Set("size",120).Build())
            .Build();
    }

    [Test]
    public async Task ShouldResolveAValidBooleanFlagWithTargetingMatchReason()
    {
        var flagKey = "bool_targeting_match";
        var want = new FlagEvaluationDetails<bool>(
            flagKey,
            true,
            ErrorType.None,
            Reason.TargetingMatch,
            "True",
            null,
            new ImmutableMetadata(Described));
        var got = await client.GetBooleanDetailsAsync(flagKey, false, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldUseBooleanDefaultValueIfTheFlagIsDisabled()
    {
        var flagKey = "disabled_bool";
        var want = new FlagEvaluationDetails<bool>(
            flagKey,
            false,
            ErrorType.None,
            Reason.Disabled,
            null,
            null);
        var got = await client.GetBooleanDetailsAsync(flagKey, false, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldErrorIfWeExpectABooleanAndGotAnotherType()
    {
        var flagKey = "string_key";
        var want = new FlagEvaluationDetails<bool>(
            flagKey,
            false,
            ErrorType.TypeMismatch,
            Reason.Error,
            "",
            "flag value string_key had unexpected type");
        var got = await client.GetBooleanDetailsAsync(flagKey, false, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldErrorIfFlagDoesNotExistsBool()
    {
        var flagKey = "does_not_exists";
        var want = new FlagEvaluationDetails<bool>(
            flagKey,
            false,
            ErrorType.FlagNotFound,
            Reason.Error,
            "",
            $"flag {flagKey} was not found in your configuration");
        var got = await client.GetBooleanDetailsAsync(flagKey, false, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldResolveAValidStringFlagWithTargetingMatchReason()
    {
        var flagKey = "string_key";
        var want = new FlagEvaluationDetails<string>(
            flagKey,
            "CC0000",
            ErrorType.None,
            Reason.TargetingMatch,
            "True",
            null,
            new ImmutableMetadata(Described));
        var got = await client.GetStringDetailsAsync(flagKey, "default", defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldUseStringDefaultValueIfTheFlagIsDisabled()
    {
        var flagKey = "disabled_string";
        var want = new FlagEvaluationDetails<string>(
            flagKey,
            "default",
            ErrorType.None,
            Reason.Disabled,
            null,
            null);
        var got = await client.GetStringDetailsAsync(flagKey, "default", defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldErrorIfWeExpectAStringAndGotAnotherType()
    {
        var flagKey = "bool_targeting_match";
        var want = new FlagEvaluationDetails<string>(
            flagKey,
            "default",
            ErrorType.TypeMismatch,
            Reason.Error,
            "",
            "flag value bool_targeting_match had unexpected type");
        var got = await client.GetStringDetailsAsync(flagKey, "default", defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldErrorIfFlagDoesNotExistsString()
    {
        var flagKey = "does_not_exists";
        var want = new FlagEvaluationDetails<string>(
            flagKey,
            "default",
            ErrorType.FlagNotFound,
            Reason.Error,
            "",
            $"flag {flagKey} was not found in your configuration");
        var got = await client.GetStringDetailsAsync(flagKey, "default", defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldResolveAValidDoubleFlagWithTargetingMatchReason()
    {
        var flagKey = "double_key";
        var want = new FlagEvaluationDetails<double>(
            flagKey,
            100.25,
            ErrorType.None,
            Reason.TargetingMatch,
            "True",
            null,
            new ImmutableMetadata(Described));
        var got = await client.GetDoubleDetailsAsync(flagKey,  123.45, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldUseDoubleDefaultValueIfTheFlagIsDisabled()
    {
        var flagKey = "disabled_float";
        var want = new FlagEvaluationDetails<double>(
            flagKey,
            123.45,
            ErrorType.None,
            Reason.Disabled,
            null,
            null);
        var got = await client.GetDoubleDetailsAsync(flagKey,  123.45, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldErrorIfWeExpectADoubleAndGotAnotherType()
    {
        var flagKey = "bool_targeting_match";
        var want = new FlagEvaluationDetails<double>(
            flagKey,
            123.45,
            ErrorType.TypeMismatch,
            Reason.Error,
            "",
            "flag value bool_targeting_match had unexpected type");
        var got = await client.GetDoubleDetailsAsync(flagKey,  123.45, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldErrorIfFlagDoesNotExistsDouble()
    {
        var flagKey = "does_not_exists";
        var want = new FlagEvaluationDetails<double>(
            flagKey,
            123.45,
            ErrorType.FlagNotFound,
            Reason.Error,
            "",
            $"flag {flagKey} was not found in your configuration");
        var got = await client.GetDoubleDetailsAsync(flagKey, 123.45, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldResolveAValidIntFlagWithTargetingMatchReason()
    {
        var flagKey = "integer_key";
        var want = new FlagEvaluationDetails<int>(
            flagKey,
            100,
            ErrorType.None,
            Reason.TargetingMatch,
            "True",
            null,
            new ImmutableMetadata(Described));
        var got = await client.GetIntegerDetailsAsync(flagKey,  123, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldUseIntDefaultValueIfTheFlagIsDisabled()
    {
        var flagKey = "disabled_int";
        var want = new FlagEvaluationDetails<int>(
            flagKey,
            123,
            ErrorType.None,
            Reason.Disabled,
            null,
            null);
        var got = await client.GetIntegerDetailsAsync(flagKey,  123, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldErrorIfWeExpectAIntAndGotAnotherType()
    {
        var flagKey = "bool_targeting_match";
        var want = new FlagEvaluationDetails<int>(
            flagKey,
            123,
            ErrorType.TypeMismatch,
            Reason.Error,
            "",
            "flag value bool_targeting_match had unexpected type");
        var got = await client.GetIntegerDetailsAsync(flagKey,  123, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldErrorIfFlagDoesNotExistsInt()
    {
        var flagKey = "does_not_exists";
        var want = new FlagEvaluationDetails<int>(
            flagKey,
            123,
            ErrorType.FlagNotFound,
            Reason.Error,
            "",
            $"flag {flagKey} was not found in your configuration");
        var got = await client.GetIntegerDetailsAsync(flagKey,  123, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldResolveAValidObjectFlagWithTargetingMatchReason()
    {
        Structure expectedStructure = new Structure(
        new Dictionary<string, Value>()
            {
                { "test4", new Value(1) },
                { "test2", new Value(false) },
                {"test3", new Value(123.3)},
                {"test", new Value("test1")},
            }
        );
        var flagKey = "object_key";
        var want = new FlagEvaluationDetails<Value>(
            flagKey,
            new Value(expectedStructure),
            ErrorType.None,
            Reason.TargetingMatch,
            "True",
            null,
            new ImmutableMetadata(Described));
        var got = await client.GetObjectDetailsAsync(flagKey,  new Value(123), defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldUseObjectDefaultValueIfTheFlagIsDisabled()
    {
        var flagKey = "disabled_int";
        var want = new FlagEvaluationDetails<Value>(
            flagKey,
            new Value(123),
            ErrorType.None,
            Reason.Disabled,
            null,
            null);
        var got = await client.GetObjectDetailsAsync(flagKey,  new Value(123), defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task ShouldErrorIfFlagDoesNotExistsObject()
    {
        var flagKey = "does_not_exists";
        var want = new FlagEvaluationDetails<Value>(
            flagKey,
            new Value(123),
            ErrorType.FlagNotFound,
            Reason.Error,
            "",
            $"flag {flagKey} was not found in your configuration");
        var got = await client.GetObjectDetailsAsync(flagKey,  new Value(123), defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task Should_resolve_a_valid_flag_with_an_apiKey()
    {
        GoFeatureFlagProvider authenticatedProvider = new GoFeatureFlagProvider(new GoFeatureFlagProviderOptions
        {
            Endpoint = relay.Url,
            Timeout = new TimeSpan(1000 * TimeSpan.TicksPerMillisecond),
            ApiKey = Scenarios.ApiKey
        });
        await Api.Instance.SetProviderAsync(authenticatedProvider);
        FeatureClient authenticatedClient = Api.Instance.GetClient("my-app");
        var flagKey = "bool_targeting_match";
        var want = new FlagEvaluationDetails<bool>(
            flagKey,
            true,
            ErrorType.None,
            Reason.TargetingMatch,
            "True",
            null,
            new ImmutableMetadata(Described));
        var got = await authenticatedClient.GetBooleanDetailsAsync(flagKey, false, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task Should_resolve_a_default_value_with_an_invalid_apiKey()
    {
        GoFeatureFlagProvider authenticatedProvider = new GoFeatureFlagProvider(new GoFeatureFlagProviderOptions
        {
            Endpoint = relay.Url,
            Timeout = new TimeSpan(1000 * TimeSpan.TicksPerMillisecond),
            ApiKey = Encoding.UTF8.GetString(Convert.FromBase64String(WrongKeyB64))
        });
        await Api.Instance.SetProviderAsync(authenticatedProvider);
        FeatureClient authenticatedClient = Api.Instance.GetClient("my-app");
        var flagKey = "bool_targeting_match";
        var want = new FlagEvaluationDetails<bool>(
            flagKey,
            false,
            ErrorType.General,
            Reason.Error,
            "",
            "invalid token used to contact GO Feature Flag relay proxy instance");
        var got = await authenticatedClient.GetBooleanDetailsAsync(flagKey, false, defaultEvaluationContext);
        ShouldMatch(got, want);
    }

    [Test]
    public async Task Should_resolve_a_default_value_with_an_empty_apiKey()
    {
        GoFeatureFlagProvider authenticatedProvider = new GoFeatureFlagProvider(new GoFeatureFlagProviderOptions
        {
            Endpoint = relay.Url,
            Timeout = new TimeSpan(1000 * TimeSpan.TicksPerMillisecond),
            ApiKey = ""
        });
        await Api.Instance.SetProviderAsync(authenticatedProvider);
        FeatureClient authenticatedClient = Api.Instance.GetClient("my-app");
        var flagKey = "bool_targeting_match";
        var want = new FlagEvaluationDetails<bool>(
            flagKey,
            false,
            ErrorType.General,
            Reason.Error,
            "",
            "invalid token used to contact GO Feature Flag relay proxy instance");
        var got = await authenticatedClient.GetBooleanDetailsAsync(flagKey, false, defaultEvaluationContext);
        ShouldMatch(got, want);
    }
}
