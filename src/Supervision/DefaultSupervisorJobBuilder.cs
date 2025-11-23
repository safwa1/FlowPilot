namespace FlowPilot.Supervision;

/// <summary>
/// Default implementation of <see cref="SupervisorJobBuilder" />.
/// </summary>
public sealed class DefaultSupervisorJobBuilder : SupervisorJobBuilder
{
    /// <summary>
    /// Builds a <see cref="SupervisorJob" /> using the configured options.
    /// </summary>
    public override SupervisorJob Build()
    {
        return new SupervisorJob(Tasks, Strategy, MaxRetries, RetryDelay);
    }
    
    /// <summary>
    /// Creates a new builder instance.
    /// </summary>
    public static DefaultSupervisorJobBuilder Create() => new();
}
