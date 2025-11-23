using FlowPilot.Tasks;

namespace FlowPilot.Events;

/// <summary>
/// Event payload describing a transition between two task states.
/// </summary>
/// <param name="Name">Name of the task that changed state.</param>
/// <param name="PreviousState">The previous task state.</param>
/// <param name="NewState">The new task state.</param>
/// <param name="Timestamp">When the transition occurred.</param>
/// <param name="Exception">Optional exception captured during the transition.</param>
public sealed record TaskStateTransitionEvent(
    string Name,
    TaskState PreviousState,
    TaskState NewState,
    DateTime Timestamp,
    Exception? Exception = null
);
