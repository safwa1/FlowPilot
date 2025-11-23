using FlowPilot.Tasks;

namespace FlowPilot.Events;

public sealed record TaskStateTransitionEvent(
    string Name,
    TaskState PreviousState,
    TaskState NewState,
    DateTime Timestamp,
    Exception? Exception = null
);