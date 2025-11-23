using FlowPilot.Tasks;

namespace FlowPilot.Events;

/// <summary>
/// Event payload emitted when a task reports a state change or progress update.
/// </summary>
/// <param name="TaskName">Name of the task that produced the event.</param>
/// <param name="NewState">The task's latest state.</param>
/// <param name="Timestamp">When the transition was recorded.</param>
/// <param name="Progress">Current progress percentage (0-100).</param>
/// <param name="ErrorMessage">Optional error message if the task faulted.</param>
/// <param name="Exception">Optional exception that caused the fault.</param>
/// <param name="Duration">Total runtime elapsed for the task, when known.</param>
public sealed record TaskStateChangedEvent(
    string TaskName,
    TaskState NewState,
    DateTime Timestamp,
    double Progress = 0,
    string? ErrorMessage = null,
    Exception? Exception = null,
    TimeSpan? Duration = null
);
