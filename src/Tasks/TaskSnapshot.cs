namespace FlowPilot.Tasks;

/// <summary>
/// Immutable snapshot of a task's state for persistence or reporting.
/// </summary>
/// <param name="Name">Name of the task.</param>
/// <param name="State">Current lifecycle state.</param>
/// <param name="Priority">Scheduling priority.</param>
/// <param name="CreatedAt">Creation timestamp.</param>
/// <param name="Duration">Elapsed runtime, if known.</param>
/// <param name="Progress">Latest reported progress percentage.</param>
public sealed record TaskSnapshot(
    string Name,
    TaskState State,
    TaskPriority Priority,
    DateTime CreatedAt,
    TimeSpan? Duration,
    double Progress
);
