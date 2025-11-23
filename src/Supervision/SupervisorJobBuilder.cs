using FlowPilot.Tasks;

namespace FlowPilot.Supervision;

/// <summary>
/// Fluent builder for configuring and creating a <see cref="SupervisorJob" />.
/// </summary>
public abstract class SupervisorJobBuilder
{
    /// <summary>
    /// The supervision strategy to apply to child tasks.
    /// </summary>
    protected SupervisionStrategy Strategy = SupervisionStrategy.RestartFailed;
    /// <summary>
    /// Maximum retry attempts when using <see cref="SupervisionStrategy.RestartFailed" />.
    /// </summary>
    protected int MaxRetries = 3;
    /// <summary>
    /// Delay between restart attempts.
    /// </summary>
    protected TimeSpan RetryDelay = TimeSpan.FromSeconds(1);
    /// <summary>
    /// Tasks to be supervised.
    /// </summary>
    protected readonly List<FlowTask> Tasks = new();

    /// <summary>
    /// Sets the supervision strategy.
    /// </summary>
    /// <param name="strategy">Strategy to apply when a task fails.</param>
    /// <returns>The builder instance.</returns>
    public SupervisorJobBuilder WithStrategy(SupervisionStrategy strategy)
    {
        Strategy = strategy;
        return this;
    }

    /// <summary>
    /// Sets the maximum number of retries when using <see cref="SupervisionStrategy.RestartFailed" />.
    /// </summary>
    /// <param name="retries">Maximum restart attempts.</param>
    /// <returns>The builder instance.</returns>
    public SupervisorJobBuilder WithMaxRetries(int retries)
    {
        MaxRetries = retries;
        return this;
    }

    /// <summary>
    /// Sets the delay between retries when using <see cref="SupervisionStrategy.RestartFailed" />.
    /// </summary>
    /// <param name="delay">Delay between restart attempts.</param>
    /// <returns>The builder instance.</returns>
    public SupervisorJobBuilder WithRetryDelay(TimeSpan delay)
    {
        RetryDelay = delay;
        return this;
    }

    /// <summary>
    /// Registers a single task to supervise.
    /// </summary>
    /// <param name="task">Task to add.</param>
    /// <returns>The builder instance.</returns>
    public SupervisorJobBuilder AddTask(FlowTask task)
    {
        Tasks.Add(task);
        return this;
    }

    /// <summary>
    /// Registers multiple tasks to supervise.
    /// </summary>
    /// <param name="tasks">Tasks to add.</param>
    /// <returns>The builder instance.</returns>
    public SupervisorJobBuilder AddTasks(params FlowTask[] tasks)
    {
        Tasks.AddRange(tasks);
        return this;
    }
    
    /// <summary>
    /// Configures a restart strategy with optional retry count and delay.
    /// </summary>
    /// <param name="maxRetries">Maximum restart attempts.</param>
    /// <param name="retryDelay">Delay between attempts; defaults to 1 second.</param>
    /// <returns>The builder instance.</returns>
    public SupervisorJobBuilder RestartFailed(int maxRetries = 3, TimeSpan? retryDelay = null)
    {
        Strategy = SupervisionStrategy.RestartFailed;
        MaxRetries = maxRetries;
        RetryDelay = retryDelay ?? TimeSpan.FromSeconds(1);
        return this;
    }

    /// <summary>
    /// Creates a configured <see cref="SupervisorJob" />.
    /// </summary>
    public abstract SupervisorJob Build();
}
