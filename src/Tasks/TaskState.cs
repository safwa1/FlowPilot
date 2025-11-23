namespace FlowPilot.Tasks;

public enum TaskState
{
    Created,
    Scheduled,
    Running,
    Paused,
    Canceled,
    Completed,
    Faulted
}