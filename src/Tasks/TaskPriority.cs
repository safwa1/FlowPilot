namespace FlowPilot.Tasks;

/// <summary>
/// Relative scheduling priority for a <see cref="FlowTask" />.
/// </summary>
public enum TaskPriority
{
    /// <summary>Lowest priority; executed after other tasks.</summary>
    Low,
    /// <summary>Default priority.</summary>
    Normal,
    /// <summary>Higher than default priority.</summary>
    High,
    /// <summary>Top priority; should be scheduled first.</summary>
    Critical
}
