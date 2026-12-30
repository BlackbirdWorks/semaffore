using System.Text.Json;
using System.Text.Json.Nodes;

namespace OfrepTests;

/// <summary>One entry of scenarios.json.</summary>
public sealed record Scenario(
    string Name, string Flag, JsonObject Context, JsonObject Body, JsonObject? Metadata, IReadOnlyList<string> AbsentMetadata)
{
    public override string ToString() => Name;
}

/// <summary>Reader of the language neutral files of ../ofrep-scenarios (see its README).</summary>
public static class Scenarios
{
    // the scenario files hold this placeholder where their public test key was; the store is served to it as it is
    // the placeholder is put together from parts: a scanner takes the whole of it for a key
    public const string ApiKey = "__" + "SCENARIO_API_KEY" + "__";

    // a field this runner does not know is an error: it would be skipped without anybody noticing
    private static readonly HashSet<string> Fields =
    [
        "name", "flag", "context", "status", "body", "bulk", "absent", "metadata", "absentMetadata", "source", "basis",
    ];

    public static string Dir
    {
        get
        {
            var dir = new DirectoryInfo(AppContext.BaseDirectory);
            while (dir != null && !File.Exists(Path.Combine(dir.FullName, "ofrep-scenarios", "scenarios.json")))
            {
                dir = dir.Parent;
            }

            return Path.Combine(dir?.FullName ?? throw new InvalidOperationException("ofrep-scenarios not found"), "ofrep-scenarios");
        }
    }

    /// <summary>The answers of a provider that differ from the scenarios, by scenario name (provider-answers.json).</summary>
    public static IReadOnlyDictionary<string, JsonObject> ProviderAnswers(string provider)
    {
        var file = JsonNode.Parse(File.ReadAllText(Path.Combine(Dir, "provider-answers.json")))!.AsObject();
        var answers = file["providers"]![provider]?["answers"]?.AsObject();
        return answers is null
            ? new Dictionary<string, JsonObject>()
            : answers.ToDictionary(p => p.Key, p => p.Value!.AsObject());
    }

    public static string FlagsYaml() => File.ReadAllText(Path.Combine(Dir, "flags.yaml"));

    public static IReadOnlyList<Scenario> Load()
    {
        var file = JsonNode.Parse(File.ReadAllText(Path.Combine(Dir, "scenarios.json")))!.AsObject();
        var scenarios = new List<Scenario>();
        foreach (var node in file["scenarios"]!.AsArray())
        {
            var obj = node!.AsObject();
            var unknown = obj.Select(p => p.Key).Where(k => !Fields.Contains(k)).ToList();
            if (unknown.Count > 0)
            {
                throw new InvalidOperationException($"scenario {obj["name"]}: unknown field {string.Join(", ", unknown)}");
            }

            scenarios.Add(new Scenario(
                obj["name"]!.GetValue<string>(),
                obj["flag"]!.GetValue<string>(),
                obj["context"]!.AsObject(),
                obj["body"]!.AsObject(),
                obj["metadata"]?.AsObject(),
                obj["absentMetadata"]?.AsArray().Select(n => n!.GetValue<string>()).ToList() ?? []));
        }

        return scenarios;
    }
}
