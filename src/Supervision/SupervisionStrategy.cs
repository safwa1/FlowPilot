namespace FlowPilot.Supervision;

/// <summary>
/// Defines how a supervisor should react when a child task fails.
/// </summary>
public enum SupervisionStrategy
{
    /// <summary>Cancel all sibling tasks when any task faults.</summary>
    StopAll,
    /// <summary>Restart the failed task up to a configured limit.</summary>
    RestartFailed,
    /// <summary>Leave other tasks unaffected when one fails.</summary>
    Ignore
}
