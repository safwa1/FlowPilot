using System.Collections.Concurrent;
using System.Diagnostics;
using FlowPilot.Events;
using FlowPilot.Supervision;
using FlowPilot.Tasks;
using Xunit;

namespace FlowPilot.Test;

public class FlowTaskTests
{
    [Fact]
    public async Task StartAsync_CompletesAndSetsDuration()
    {
        var task = FlowTask.NewTask($"Simple-{Guid.NewGuid()}", async (ct, wait) =>
        {
            await wait();
            ct.ThrowIfCancellationRequested();
        });

        await task.StartAsync();
        var snapshot = await task.Completion;

        Assert.Equal(TaskState.Completed, task.State);
        Assert.Equal(TaskState.Completed, snapshot.State);
        Assert.NotNull(task.Duration);
        Assert.Null(task.LastException);
    }

    [Fact]
    public async Task PauseAndResume_AllowsTaskToContinue()
    {
        var iterations = 0;
        var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var task = FlowTask.NewTask($"Pause-{Guid.NewGuid()}", async (ct, wait) =>
        {
            while (!ct.IsCancellationRequested && iterations < 3)
            {
                await wait();
                ct.ThrowIfCancellationRequested();
                Interlocked.Increment(ref iterations);
                await Task.Delay(10, ct);
            }

            completed.TrySetResult(true);
        });

        var start = task.StartAsync();
        Assert.True(await WaitForConditionAsync(() => task.State == TaskState.Running, TimeSpan.FromSeconds(1)));

        task.Pause();
        Assert.True(await WaitForConditionAsync(() => task.State == TaskState.Paused, TimeSpan.FromSeconds(1)));

        task.Resume();
        Assert.True(await WaitForConditionAsync(() => task.State == TaskState.Running, TimeSpan.FromSeconds(1)));

        await Task.WhenAll(start, completed.Task);
        Assert.Equal(TaskState.Completed, task.State);
        Assert.True(iterations >= 3);
    }

    [Fact]
    public async Task ReportProgress_NotifiesObservers()
    {
        var observer = new TaskEventObserver();
        FlowTask? task = null;
        task = FlowTask.NewTask($"Progress-{Guid.NewGuid()}", async (ct, wait) =>
        {
            await wait();
            foreach (var value in new[] { 10, 50, 100 })
            {
                ct.ThrowIfCancellationRequested();
                task?.Report(value);
                await Task.Delay(5, ct);
            }
        });

        using var subscription = task.Subscribe(observer);

        await task.StartAsync();
        await task.Completion;

        var progressValues = observer.Events
            .Where(e => e.TaskName == task.Name)
            .Select(e => e.Progress)
            .ToArray();

        Assert.Contains(10, progressValues);
        Assert.Contains(50, progressValues);
        Assert.Contains(100, progressValues);
        Assert.True(observer.Completed);
        Assert.Null(observer.Error);
    }

    [Fact]
    public async Task Dependencies_AreAwaitedBeforeStart()
    {
        var dependencyUnblock = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var dependencyFinished = new TaskCompletionSource<DateTime>(TaskCreationOptions.RunContinuationsAsynchronously);
        var taskA = FlowTask.NewTask($"DepA-{Guid.NewGuid()}", async (ct, wait) =>
        {
            await wait();
            await dependencyUnblock.Task;
            dependencyFinished.TrySetResult(DateTime.UtcNow);
        });

        var dependentStarted = new TaskCompletionSource<DateTime>(TaskCreationOptions.RunContinuationsAsynchronously);
        var taskB = FlowTask.NewTask($"DepB-{Guid.NewGuid()}", async (ct, wait) =>
        {
            await wait();
            dependentStarted.TrySetResult(DateTime.UtcNow);
        }).After(taskA);

        var runB = taskB.StartAsync();
        var runA = taskA.StartAsync();

        await Task.Delay(50);
        Assert.False(dependentStarted.Task.IsCompleted);

        dependencyUnblock.SetResult(true);
        await Task.WhenAll(runA, runB);

        var startedAt = await dependentStarted.Task;
        var finishedAt = await dependencyFinished.Task;
        Assert.True(startedAt >= finishedAt);
    }

    [Fact]
    public async Task RunAllAsync_CleansUpCompletedTasks_WhenAutoCleanupEnabled()
    {
        var manager = FlowTaskManager.Shared.WithAutoCleanup(true);
        var task1 = FlowTask.NewTask($"ManagerA-{Guid.NewGuid()}", async (ct, wait) =>
        {
            await wait();
        });
        var task2 = FlowTask.NewTask($"ManagerB-{Guid.NewGuid()}", async (ct, wait) =>
        {
            await wait();
        });

        manager.Add(task1);
        manager.Add(task2);

        await manager.RunAllAsync();

        Assert.Empty(manager.All);
    }

    [Fact]
    public async Task RunAllAsync_RespectsAutoCleanupSetting()
    {
        var manager = FlowTaskManager.Shared.WithAutoCleanup(false);
        var name1 = $"ManagerNoCleanupA-{Guid.NewGuid()}";
        var name2 = $"ManagerNoCleanupB-{Guid.NewGuid()}";

        var task1 = FlowTask.NewTask(name1, async (ct, wait) => await wait());
        var task2 = FlowTask.NewTask(name2, async (ct, wait) => await wait());

        manager.Add(task1);
        manager.Add(task2);

        await manager.RunAllAsync();

        Assert.Contains(manager.All, t => t.Name == name1 && t.State == TaskState.Completed);
        Assert.Contains(manager.All, t => t.Name == name2 && t.State == TaskState.Completed);

        // cleanup for other tests
        manager.Remove(name1);
        manager.Remove(name2);
        manager.WithAutoCleanup(true);
    }

    [Fact]
    public async Task Supervisor_RestartsFailedTask_UntilSuccess()
    {
        var attempts = 0;
        var task = FlowTask.NewTask($"Supervisor-Retry-{Guid.NewGuid()}", async (ct, wait) =>
        {
            await wait();
            ct.ThrowIfCancellationRequested();
            var current = Interlocked.Increment(ref attempts);
            if (current == 1)
                throw new InvalidOperationException("fail once");
        });

        var supervisor = new SupervisorJob(new[] { task }, SupervisionStrategy.RestartFailed, maxRetries: 2, retryDelay: TimeSpan.FromMilliseconds(10));

        await supervisor.StartAllAsync();

        Assert.Equal(2, attempts);
        Assert.Equal(TaskState.Completed, task.State);
    }

    [Fact]
    public async Task Supervisor_StopAll_CancelsSiblingsOnFailure()
    {
        var failing = FlowTask.NewTask($"Supervisor-Fail-{Guid.NewGuid()}", async (ct, wait) =>
        {
            await wait();
            throw new InvalidOperationException("boom");
        });

        var canceled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var longRunning = FlowTask.NewTask($"Supervisor-Long-{Guid.NewGuid()}", async (ct, wait) =>
        {
            try
            {
                while (true)
                {
                    await wait();
                    ct.ThrowIfCancellationRequested();
                    await Task.Delay(20, ct);
                }
            }
            catch (OperationCanceledException)
            {
                canceled.TrySetResult(true);
                throw;
            }
        });

        var supervisor = new SupervisorJob(new[] { failing, longRunning }, SupervisionStrategy.StopAll);

        await supervisor.StartAllAsync();

        await Task.WhenAny(canceled.Task, Task.Delay(500));
        Assert.True(canceled.Task.IsCompleted);
        Assert.Equal(TaskState.Faulted, failing.State);
        Assert.Equal(TaskState.Canceled, longRunning.State);
    }

    private static async Task<bool> WaitForConditionAsync(Func<bool> condition, TimeSpan timeout, TimeSpan? pollInterval = null)
    {
        var delay = pollInterval ?? TimeSpan.FromMilliseconds(10);
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < timeout)
        {
            if (condition()) return true;
            await Task.Delay(delay);
        }

        return condition();
    }

    private sealed class TaskEventObserver : IObserver<TaskStateChangedEvent>
    {
        private readonly ConcurrentBag<TaskStateChangedEvent> _events = new();

        public IReadOnlyCollection<TaskStateChangedEvent> Events => _events;
        public bool Completed { get; private set; }
        public Exception? Error { get; private set; }

        public void OnCompleted()
        {
            Completed = true;
        }

        public void OnError(Exception error)
        {
            Error = error;
        }

        public void OnNext(TaskStateChangedEvent value)
        {
            _events.Add(value);
        }
    }
}
