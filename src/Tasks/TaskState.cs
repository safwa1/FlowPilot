namespace FlowPilot.Tasks;

/// <summary>
/// Lifecycle states for a <see cref="FlowTask" />.
/// </summary>
public enum TaskState
{
    /// <summary>Task is created but has not been scheduled.</summary>
    Created,
    /// <summary>Task is scheduled to run after a delay.</summary>
    Scheduled,
    /// <summary>Task is currently executing.</summary>
    Running,
    /// <summary>Task execution is paused cooperatively.</summary>
    Paused,
    /// <summary>Task was canceled.</summary>
    Canceled,
    /// <summary>Task completed successfully.</summary>
    Completed,
    /// <summary>Task threw an exception.</summary>
    Faulted
}
