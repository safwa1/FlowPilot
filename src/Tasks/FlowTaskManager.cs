using System.Collections.Concurrent;
using FlowPilot.Events;

namespace FlowPilot.Tasks;

/// <summary>
/// Singleton registry and coordinator for <see cref="FlowTask" /> instances.
/// </summary>
public sealed class FlowTaskManager : IObserver<TaskStateChangedEvent>
{
    private static readonly Lazy<FlowTaskManager> Instance = new(() => new FlowTaskManager());

    /// <summary>
    /// Shared singleton instance.
    /// </summary>
    public static FlowTaskManager Shared => Instance.Value;

    private readonly ConcurrentDictionary<string, FlowTask> _tasks = new();

    /// <summary>
    /// Raised when any registered task reports a state change or progress update.
    /// </summary>
    public event Action<TaskStateChangedEvent>? TaskChanged;

    /// <summary>
    /// Raised when any registered task transitions between states.
    /// </summary>
    public event Action<TaskStateTransitionEvent>? TaskTransitioned;

    private bool _autoCleanup = true;

    private FlowTaskManager()
    {
    }

    /// <summary>
    /// Returns all known tasks ordered by priority (highest first).
    /// </summary>
    public IEnumerable<FlowTask> All => _tasks.Values.OrderByDescending(t => t.Priority);

    /// <summary>
    /// Adds a task to the manager and subscribes to its events.
    /// </summary>
    /// <param name="task">Task to register.</param>
    /// <returns><c>true</c> if the task was added; <c>false</c> if a task with the same name already exists.</returns>
    public bool Add(FlowTask task)
    {
        if (!_tasks.TryAdd(task.Name, task))
            return false;

        // subscribe to state changes
        task.Subscribe(this);
        // subscribe to transitions if available
        task.StateTransitioned += OnTaskTransitioned;

        return true;
    }

    private void OnTaskTransitioned(TaskStateTransitionEvent evt)
    {
        TaskTransitioned?.Invoke(evt);
        if (evt.NewState is TaskState.Completed or TaskState.Canceled or TaskState.Faulted) CleanupCompleted();
    }

    /// <summary>
    /// Starts all registered tasks and waits for completion.
    /// </summary>
    public async Task RunAllAsync()
    {
        var tasks = All.Select(t => t.Completion).ToArray();
        
        // Start all tasks
        foreach (var t in All)
        {
            _ = Task.Run(t.StartAsync);
        }
        
        // Wait for all to complete
        try
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch
        {
            // Some tasks may have faulted, but we still want to wait for all
        }
    }

    /// <summary>
    /// Pauses all registered tasks.
    /// </summary>
    public Task PauseAllAsync()
    {
        foreach (var t in _tasks.Values) t.Pause();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Resumes all registered tasks.
    /// </summary>
    public Task ResumeAllAsync()
    {
        foreach (var t in _tasks.Values) t.Resume();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Cancels a task by name if it is registered.
    /// </summary>
    public Task CancelAsync(string name)
    {
        if (_tasks.TryGetValue(name, out var t))
            t.Cancel();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Pauses a task by name if it is registered.
    /// </summary>
    public Task PauseAsync(string name)
    {
        if (_tasks.TryGetValue(name, out var t))
            t.Pause();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Resumes a task by name if it is registered.
    /// </summary>
    public Task ResumeAsync(string name)
    {
        if (_tasks.TryGetValue(name, out var t))
            t.Resume();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Cancels all registered tasks.
    /// </summary>
    public Task CancelAllAsync()
    {
        foreach (var t in _tasks.Values) t.Cancel();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Removes and cancels a task by name.
    /// </summary>
    public void Remove(string name)
    {
        if (_tasks.TryRemove(name, out var t))
            t.Cancel();
    }

    /// <summary>
    /// Enables or disables automatic cleanup of completed/faulted tasks.
    /// </summary>
    /// <param name="autoCleanup">Whether to remove finished tasks automatically.</param>
    /// <returns>The manager instance.</returns>
    public FlowTaskManager WithAutoCleanup(bool autoCleanup)
    {
        _autoCleanup = autoCleanup;
        return this;
    }

    private void CleanupCompleted()
    {
        if (!_autoCleanup) return;
        var completed = _tasks
            .Where(kv => kv.Value.State is TaskState.Completed or TaskState.Canceled or TaskState.Faulted)
            .Select(kv => kv.Key).ToList();
        foreach (var name in completed) _tasks.TryRemove(name, out _);
    }

    /// <inheritdoc />
    public void OnNext(TaskStateChangedEvent evt)
    {
        TaskChanged?.Invoke(evt);
        if (evt.NewState is TaskState.Completed or TaskState.Canceled or TaskState.Faulted) CleanupCompleted();
    }

    /// <inheritdoc />
    public void OnError(Exception error)
    {
        TaskChanged?.Invoke(new TaskStateChangedEvent(
            "FlowTaskManager",
            TaskState.Faulted,
            DateTime.Now,
            0,
            error.Message,
            Exception: error
        ));
    }

    /// <inheritdoc />
    public void OnCompleted()
    {
        TaskChanged?.Invoke(new TaskStateChangedEvent(
            "FlowTaskManager",
            TaskState.Completed,
            DateTime.Now,
            100
        ));
    }

    /// <summary>
    /// Adds a task to the shared manager.
    /// </summary>
    /// <param name="task">Task to register.</param>
    /// <returns>The shared manager instance.</returns>
    public static FlowTaskManager AddTask(FlowTask task)
    {
        Shared.Add(task);
        return Shared;
    }

    /// <summary>
    /// Starts all tasks registered in the shared manager.
    /// </summary>
    public static Task RunAllTasksAsync()
    {
        return Shared.RunAllAsync();
    }
}
