using Microsoft.Extensions.Configuration;

namespace DelayQ.Sample;

/// <summary>Bind the sample's startup settings and catch stale overrides before connecting to Redis.</summary>
internal sealed class QueueSettings
{
    private readonly IConfigurationSection _defaults;
    private readonly IConfigurationSection _queues;
    private readonly HashSet<string> _unmatched;

    public QueueSettings(IConfiguration configuration)
    {
        var settings = RequireObject(configuration.GetRequiredSection("DelayQ"));
        foreach (var child in settings.GetChildren())
        {
            if (!child.Key.Equals("Defaults", StringComparison.OrdinalIgnoreCase) &&
                !child.Key.Equals("Queues", StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException($"Unknown configuration section '{child.Path}'.");
        }
        _defaults = RequireObject(settings.GetRequiredSection("Defaults"));
        _queues = RequireObject(settings.GetSection("Queues"));
        _unmatched = _queues.GetChildren().Select(s => RequireObject(s).Key).ToHashSet(StringComparer.OrdinalIgnoreCase);
    }

    private static IConfigurationSection RequireObject(IConfigurationSection section)
    {
        if (section.Value is not null)
            throw new InvalidOperationException($"Expected a configuration object at '{section.Path}'.");
        return section;
    }

    public void Apply(DelayQueueOptions options)
    {
        // Look up the message type before binding a different physical queue name.
        var overrides = _queues.GetSection(options.QueueName);
        _unmatched.Remove(options.QueueName);
        _defaults.Bind(options, b => b.ErrorOnUnknownConfiguration = true);
        overrides.Bind(options, b => b.ErrorOnUnknownConfiguration = true);
    }

    public void ValidateMatches()
    {
        if (_unmatched.Count > 0)
            throw new InvalidOperationException($"No matching handler for DelayQ:Queues entries {string.Join(", ", _unmatched)}.");
    }
}
